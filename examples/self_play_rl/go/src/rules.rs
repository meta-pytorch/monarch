/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Go rules: captures, suicide, positional superko, area scoring, and the
//! `GameState` implementation that native search and the Python API share.

use std::sync::Arc;

use mcts::GameState;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

pub(crate) const EMPTY: i8 = 0;
pub(crate) const BLACK: i8 = 1;
const WHITE: i8 = -1;
const GO_MAX_TURNS_PER_BOARD_POINT: usize = 2;
const NO_GROUP: usize = usize::MAX;

/// Return the number of turns after which self-play stops a game and scores it.
///
/// It is twice the number of points, counting passes: 722 turns on a 19x19 board.
///
/// ```ignore
/// assert_eq!(go_max_turns(19 * 19), 722);
/// ```
pub(crate) const fn go_max_turns(board_cells: usize) -> usize {
    board_cells.saturating_mul(GO_MAX_TURNS_PER_BOARD_POINT)
}

/// Scramble a number so that similar inputs give unrelated outputs (SplitMix64).
fn mix_fingerprint(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);

    value ^ (value >> 31)
}

/// Hash one point together with what is on it.
fn board_cell_fingerprint(index: usize, value: i8) -> u64 {
    mix_fingerprint(((index as u64) << 8) | value as u8 as u64)
}

/// Hash a whole board, for finding repeated positions quickly.
///
/// Changing one point changes the hash in a way that can be computed from that
/// point alone. Two different boards can share a hash, so a match must be confirmed
/// by comparing the boards.
///
/// ```ignore
/// let empty = [EMPTY; 25];
/// let mut stone = empty;
/// stone[12] = BLACK;
/// assert_ne!(board_fingerprint(&stone), board_fingerprint(&empty));
///
/// stone[12] = EMPTY;
/// assert_eq!(board_fingerprint(&stone), board_fingerprint(&empty));
/// ```
pub(crate) fn board_fingerprint<const BOARD_CELLS: usize>(board: &[i8; BOARD_CELLS]) -> u64 {
    board
        .iter()
        .enumerate()
        .map(|(index, value)| board_cell_fingerprint(index, *value))
        .fold(0, |fingerprint, value| fingerprint ^ value)
}

/// Which group each stone belongs to, and how many liberties each group has.
///
/// A group is named after its first point. `liberty_counts` is only meaningful at
/// that point, and empty points have the group `NO_GROUP`.
struct GoGroupAnalysis<const BOARD_CELLS: usize> {
    group_ids: [usize; BOARD_CELLS],
    liberty_counts: [usize; BOARD_CELLS],
}

/// One earlier board and its hash.
#[derive(Clone, Debug)]
struct GoHistoryEntry<const BOARD_CELLS: usize> {
    position: [i8; BOARD_CELLS],
    fingerprint: u64,
}

/// Every board of one game, oldest first, ending with the current one.
///
/// A pass adds the same board again. The history is needed to forbid repeated
/// positions and for the network, which sees the last eight boards.
///
/// Cloning is cheap: turns that were really played are shared between clones, and
/// turns tried during one search simulation are kept in a separate list.
#[derive(Clone, Debug)]
pub(crate) struct GoHistory<const BOARD_CELLS: usize> {
    committed_positions: Arc<Vec<[i8; BOARD_CELLS]>>,
    committed_fingerprints: Arc<Vec<u64>>,
    speculative: Vec<GoHistoryEntry<BOARD_CELLS>>,
}

/// Histories are equal when they hold the same positions, however those are split into
/// committed and speculative entries.
impl<const BOARD_CELLS: usize> PartialEq for GoHistory<BOARD_CELLS> {
    fn eq(&self, other: &Self) -> bool {
        self.entries().eq(other.entries())
    }
}

impl<const BOARD_CELLS: usize> GoHistory<BOARD_CELLS> {
    /// Start a history from boards that were really played, oldest first.
    fn new(positions: Vec<[i8; BOARD_CELLS]>) -> Self {
        let fingerprints = positions.iter().map(board_fingerprint).collect();

        Self {
            committed_positions: Arc::new(positions),
            committed_fingerprints: Arc::new(fingerprints),
            speculative: Vec::new(),
        }
    }

    /// Iterate every board, oldest first, including those tried in a simulation.
    ///
    /// ```ignore
    /// let mut game = GoState::<5, 25, 26>::initial(0.5);
    /// game.step_in_place(12).unwrap();
    /// game.step_in_place(25).unwrap(); // the pass adds the same board again
    /// let boards: Vec<_> = game.history.positions().collect();
    /// assert_eq!(boards, [&[EMPTY; 25], &game.board, &game.board]);
    /// ```
    pub(crate) fn positions(&self) -> impl DoubleEndedIterator<Item = &[i8; BOARD_CELLS]> {
        self.committed_positions
            .iter()
            .chain(self.speculative.iter().map(|entry| &entry.position))
    }

    /// Iterate every board with its hash, oldest first.
    fn entries(&self) -> impl Iterator<Item = (&[i8; BOARD_CELLS], u64)> {
        self.committed_positions
            .iter()
            .zip(self.committed_fingerprints.iter().copied())
            .chain(
                self.speculative
                    .iter()
                    .map(|entry| (&entry.position, entry.fingerprint)),
            )
    }

    /// Return whether `matches` accepts any earlier board that has this hash.
    ///
    /// `matches` must compare the boards themselves, because hashes can collide.
    fn any_position(
        &self,
        fingerprint: u64,
        mut matches: impl FnMut(&[i8; BOARD_CELLS]) -> bool,
    ) -> bool {
        self.committed_positions
            .iter()
            .zip(self.committed_fingerprints.iter())
            .any(|(position, candidate_fingerprint)| {
                *candidate_fingerprint == fingerprint && matches(position)
            })
            || self
                .speculative
                .iter()
                .any(|entry| entry.fingerprint == fingerprint && matches(&entry.position))
    }

    /// Add a board that was really played.
    ///
    /// Any boards tried during a simulation become part of the game too.
    fn push_committed(&mut self, board: [i8; BOARD_CELLS], fingerprint: u64) {
        let speculative = std::mem::take(&mut self.speculative);
        let positions = Arc::make_mut(&mut self.committed_positions);
        positions.reserve(speculative.len() + 1);
        positions.extend(speculative.iter().map(|entry| entry.position));
        positions.push(board);

        let fingerprints = Arc::make_mut(&mut self.committed_fingerprints);
        fingerprints.reserve(speculative.len() + 1);
        fingerprints.extend(speculative.iter().map(|entry| entry.fingerprint));
        fingerprints.push(fingerprint);
    }

    /// Add a board tried during one simulation, without touching the shared game.
    fn push_speculative(&mut self, board: [i8; BOARD_CELLS], fingerprint: u64) {
        self.speculative.push(GoHistoryEntry {
            position: board,
            fingerprint,
        });
    }
}

/// Why a point move is illegal; the messages are the Python `ValueError` texts.
#[derive(Debug, PartialEq)]
enum PointMoveError {
    Occupied,
    Suicide,
    Superko,
}

impl PointMoveError {
    /// Return the Python `ValueError` that explains this to the caller.
    fn into_py_err(self) -> PyErr {
        PyValueError::new_err(match self {
            Self::Occupied => "that point is already occupied",
            Self::Suicide => "suicide is illegal",
            Self::Superko => "that move is illegal due to positional superko",
        })
    }
}

/// A Go position and the game that led to it.
///
/// The rules:
///
/// - Capturing works as usual. Suicide is illegal.
/// - No move may recreate any earlier board of the game, whoever's turn it was
///   (positional superko). A pass is always allowed.
/// - Two passes in a row end the game.
/// - The score is area: stones plus surrounded points. White gets `komi` extra. All
///   stones left on the board count as alive.
///
/// Actions number the points row by row from 0, and the last action is a pass. On a
/// 5x5 board, 12 is the centre and 25 is a pass. A board holds 1 for black, -1 for
/// white, and 0 for empty.
///
/// `BOARD_CELLS` must be `BOARD_SIZE` squared, and `ACTIONS` one more than that.
///
/// ```ignore
/// let mut game = GoState::<5, 25, 26>::initial(0.5);
/// game.step_in_place(12).unwrap(); // black plays the centre
/// game.step_in_place(25).unwrap(); // white passes
/// game.step_in_place(25).unwrap(); // black passes, which ends the game
/// assert!(game.is_terminal());
/// assert_eq!(game.black_score_margin(), 24.5);
/// assert_eq!((game.to_play, game.terminal_value()), (WHITE, -1.0)); // white lost
/// ```
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct GoState<const BOARD_SIZE: usize, const BOARD_CELLS: usize, const ACTIONS: usize> {
    pub(crate) board: [i8; BOARD_CELLS],
    pub(crate) to_play: i8,
    consecutive_passes: usize,
    komi: f32,
    board_fingerprint: u64,
    pub(crate) history: GoHistory<BOARD_CELLS>,
}

impl<const BOARD_SIZE: usize, const BOARD_CELLS: usize, const ACTIONS: usize>
    GoState<BOARD_SIZE, BOARD_CELLS, ACTIONS>
{
    /// Build a position from its parts. An empty `history` means there were no earlier boards.
    fn new(
        board: [i8; BOARD_CELLS],
        to_play: i8,
        consecutive_passes: usize,
        komi: f32,
        history: Vec<[i8; BOARD_CELLS]>,
    ) -> Self {
        let history = if history.is_empty() {
            vec![board]
        } else {
            history
        };

        Self {
            board,
            to_play,
            consecutive_passes,
            komi,
            board_fingerprint: board_fingerprint(&board),
            history: GoHistory::new(history),
        }
    }

    /// Return the empty board, with black to play.
    ///
    /// ```ignore
    /// let game = GoState::<5, 25, 26>::initial(0.5);
    /// assert_eq!((game.board, game.to_play), ([EMPTY; 25], BLACK));
    /// ```
    pub(crate) fn initial(komi: f32) -> Self {
        Self::new([EMPTY; BOARD_CELLS], BLACK, 0, komi, Vec::new())
    }

    /// Return the action number of a pass, which is the last one.
    fn pass_action(&self) -> usize {
        BOARD_CELLS
    }

    /// Return the board after playing at a point, or why that is illegal.
    ///
    /// `action` must be a point, not a pass. `self` does not change.
    ///
    /// ```ignore
    /// let mut game = GoState::<5, 25, 26>::initial(0.5);
    /// for action in [1, 24, 5] {
    ///     game.step_in_place(action).unwrap(); // black takes both points next to corner 0
    /// }
    /// assert_eq!(game.checked_point_move(1), Err(PointMoveError::Occupied));
    /// assert_eq!(game.checked_point_move(0), Err(PointMoveError::Suicide));
    /// assert!(game.checked_point_move(12).is_ok());
    /// ```
    fn checked_point_move(&self, action: usize) -> Result<[i8; BOARD_CELLS], PointMoveError> {
        if self.board[action] != EMPTY {
            return Err(PointMoveError::Occupied);
        }

        let board = self.place_stone_and_capture(action);

        if !self.group_has_liberty(&board, action) {
            return Err(PointMoveError::Suicide);
        }

        if self.position_history_contains(&board) {
            return Err(PointMoveError::Superko);
        }

        Ok(board)
    }

    /// Return the board after placing a stone and removing what it captures.
    ///
    /// The point must be empty. Suicide and repeated positions are not checked.
    ///
    /// ```ignore
    /// let mut game = GoState::<5, 25, 26>::initial(0.5);
    /// game.step_in_place(1).unwrap(); // black
    /// game.step_in_place(0).unwrap(); // white, in the corner
    /// let board = game.place_stone_and_capture(5); // black takes its last liberty
    /// assert_eq!((board[0], board[5]), (EMPTY, BLACK));
    /// ```
    fn place_stone_and_capture(&self, action: usize) -> [i8; BOARD_CELLS] {
        debug_assert_eq!(self.board[action], EMPTY);
        let mut board = self.board;
        board[action] = self.to_play;
        let (neighbors, neighbor_count) = self.neighbors(action);
        let mut group = [0; BOARD_CELLS];

        for neighbor in neighbors[..neighbor_count].iter().copied() {
            if board[neighbor] != -self.to_play {
                continue;
            }

            let (group_len, liberty_count) =
                self.group_stones_and_liberty_count(&board, neighbor, &mut group);

            if liberty_count > 0 {
                continue;
            }

            for &stone in &group[..group_len] {
                board[stone] = EMPTY;
            }
        }

        board
    }

    /// Write the points of the group at `start` into `group`, and count its liberties.
    ///
    /// Return the group's size and liberty count, or (0, 0) if the point is empty.
    ///
    /// ```ignore
    /// let mut game = GoState::<5, 25, 26>::initial(0.5);
    /// game.step_in_place(12).unwrap();
    /// let mut group = [0; 25];
    /// let found = game.group_stones_and_liberty_count(&game.board, 12, &mut group);
    /// assert_eq!(found, (1, 4)); // one stone with four liberties
    /// assert_eq!(group[0], 12);
    /// ```
    fn group_stones_and_liberty_count(
        &self,
        board: &[i8; BOARD_CELLS],
        start: usize,
        group: &mut [usize; BOARD_CELLS],
    ) -> (usize, usize) {
        let color = board[start];

        if color == EMPTY {
            return (0, 0);
        }

        let mut seen = [false; BOARD_CELLS];
        let mut liberty_seen = [false; BOARD_CELLS];
        let mut pending = [0; BOARD_CELLS];
        let mut pending_len = 1;
        let mut group_len = 0;
        let mut liberty_count = 0;
        pending[0] = start;
        seen[start] = true;

        while pending_len > 0 {
            pending_len -= 1;
            let stone = pending[pending_len];
            group[group_len] = stone;
            group_len += 1;
            let (neighbors, neighbor_count) = self.neighbors(stone);

            for neighbor in neighbors[..neighbor_count].iter().copied() {
                let neighbor_color = board[neighbor];

                if neighbor_color == EMPTY {
                    if !liberty_seen[neighbor] {
                        liberty_seen[neighbor] = true;
                        liberty_count += 1;
                    }
                } else if neighbor_color == color && !seen[neighbor] {
                    seen[neighbor] = true;
                    pending[pending_len] = neighbor;
                    pending_len += 1;
                }
            }
        }

        (group_len, liberty_count)
    }

    /// Return whether the group at `start` has a liberty. True for an empty point.
    ///
    /// ```ignore
    /// let game = GoState::<5, 25, 26>::initial(0.5);
    /// let mut board = [EMPTY; 25];
    /// board[0] = WHITE;
    /// assert!(game.group_has_liberty(&board, 0));
    ///
    /// board[1] = BLACK;
    /// board[5] = BLACK;
    /// assert!(!game.group_has_liberty(&board, 0));
    /// ```
    fn group_has_liberty(&self, board: &[i8; BOARD_CELLS], start: usize) -> bool {
        let color = board[start];

        if color == EMPTY {
            return true;
        }

        let mut seen = [false; BOARD_CELLS];
        let mut pending = [0; BOARD_CELLS];
        let mut pending_len = 1;
        pending[0] = start;
        seen[start] = true;

        while pending_len > 0 {
            pending_len -= 1;
            let stone = pending[pending_len];
            let (neighbors, neighbor_count) = self.neighbors(stone);

            for neighbor in neighbors[..neighbor_count].iter().copied() {
                let neighbor_color = board[neighbor];

                if neighbor_color == EMPTY {
                    return true;
                }

                if neighbor_color == color && !seen[neighbor] {
                    seen[neighbor] = true;
                    pending[pending_len] = neighbor;
                    pending_len += 1;
                }
            }
        }

        false
    }

    /// Return whether the group at `start` would keep a liberty if `filled_point` were taken.
    #[cfg(test)]
    fn group_has_liberty_after_filling(
        &self,
        board: &[i8; BOARD_CELLS],
        start: usize,
        filled_point: usize,
    ) -> bool {
        let color = board[start];

        if color == EMPTY {
            return true;
        }

        let mut seen = [false; BOARD_CELLS];
        let mut pending = [0; BOARD_CELLS];
        let mut pending_len = 1;
        pending[0] = start;
        seen[start] = true;

        while pending_len > 0 {
            pending_len -= 1;
            let stone = pending[pending_len];
            let (neighbors, neighbor_count) = self.neighbors(stone);

            for neighbor in neighbors[..neighbor_count].iter().copied() {
                let neighbor_color = board[neighbor];

                if neighbor_color == EMPTY {
                    if neighbor != filled_point {
                        return true;
                    }
                } else if neighbor_color == color && !seen[neighbor] {
                    seen[neighbor] = true;
                    pending[pending_len] = neighbor;
                    pending_len += 1;
                }
            }
        }

        false
    }

    /// Return the points next to `index` and how many there are: 2 in a corner, up to 4.
    ///
    /// Entries past that count are unused.
    ///
    /// ```ignore
    /// let game = GoState::<5, 25, 26>::initial(0.5);
    /// let (corner, count) = game.neighbors(0);
    /// assert_eq!(corner[..count], [5, 1]);
    /// let (centre, count) = game.neighbors(12);
    /// assert_eq!(centre[..count], [7, 17, 11, 13]);
    /// ```
    fn neighbors(&self, index: usize) -> ([usize; 4], usize) {
        let row = index / BOARD_SIZE;
        let col = index % BOARD_SIZE;
        let mut neighbors = [0; 4];
        let mut count = 0;

        if row > 0 {
            neighbors[count] = index - BOARD_SIZE;
            count += 1;
        }

        if row + 1 < BOARD_SIZE {
            neighbors[count] = index + BOARD_SIZE;
            count += 1;
        }

        if col > 0 {
            neighbors[count] = index - 1;
            count += 1;
        }

        if col + 1 < BOARD_SIZE {
            neighbors[count] = index + 1;
            count += 1;
        }

        (neighbors, count)
    }

    /// Return whether this exact board has already occurred in the game.
    ///
    /// ```ignore
    /// let mut game = GoState::<5, 25, 26>::initial(0.5);
    /// game.step_in_place(12).unwrap();
    /// assert!(game.position_history_contains(&[EMPTY; 25])); // the start of the game
    /// assert!(!game.position_history_contains(&[BLACK; 25]));
    /// ```
    fn position_history_contains(&self, board: &[i8; BOARD_CELLS]) -> bool {
        self.history
            .any_position(board_fingerprint(board), |candidate| candidate == board)
    }

    /// Return whether placing a stone at `action` would recreate an earlier board.
    ///
    /// Only for moves that capture nothing. It avoids building the new board.
    fn position_history_contains_after_placement(&self, action: usize) -> bool {
        let fingerprint = self.board_fingerprint
            ^ board_cell_fingerprint(action, self.board[action])
            ^ board_cell_fingerprint(action, self.to_play);

        self.history.any_position(fingerprint, |candidate| {
            candidate.iter().copied().enumerate().all(|(index, value)| {
                let expected = if index == action {
                    self.to_play
                } else {
                    self.board[index]
                };

                value == expected
            })
        })
    }

    /// Find every group and its liberties in one pass over the board.
    ///
    /// ```ignore
    /// let mut game = GoState::<5, 25, 26>::initial(0.5);
    /// for action in [11, 0, 12] {
    ///     game.step_in_place(action).unwrap(); // black: 11 and 12, white: 0
    /// }
    /// let groups = game.analyze_groups();
    /// assert_eq!((groups.group_ids[12], groups.liberty_counts[11]), (11, 6));
    /// assert_eq!((groups.group_ids[0], groups.liberty_counts[0]), (0, 2));
    /// assert_eq!(groups.group_ids[24], NO_GROUP);
    /// ```
    fn analyze_groups(&self) -> GoGroupAnalysis<BOARD_CELLS> {
        let mut group_ids = [NO_GROUP; BOARD_CELLS];
        let mut liberty_counts = [0; BOARD_CELLS];
        let mut liberty_groups = [NO_GROUP; BOARD_CELLS];
        let mut pending = [0; BOARD_CELLS];

        for start in 0..BOARD_CELLS {
            let color = self.board[start];

            if color == EMPTY || group_ids[start] != NO_GROUP {
                continue;
            }

            let group_id = start;
            let mut pending_len = 1;
            pending[0] = start;
            group_ids[start] = group_id;

            while pending_len > 0 {
                pending_len -= 1;
                let stone = pending[pending_len];
                let (neighbors, neighbor_count) = self.neighbors(stone);

                for neighbor in neighbors[..neighbor_count].iter().copied() {
                    let neighbor_color = self.board[neighbor];

                    if neighbor_color == EMPTY {
                        if liberty_groups[neighbor] != group_id {
                            liberty_groups[neighbor] = group_id;
                            liberty_counts[group_id] += 1;
                        }
                    } else if neighbor_color == color && group_ids[neighbor] == NO_GROUP {
                        group_ids[neighbor] = group_id;
                        pending[pending_len] = neighbor;
                        pending_len += 1;
                    }
                }
            }
        }

        GoGroupAnalysis {
            group_ids,
            liberty_counts,
        }
    }

    /// Return whether playing at a point is legal, using groups found beforehand.
    ///
    /// This is the fast check behind `legal_point_actions`. `analysis` must describe the
    /// current board.
    fn is_legal_point_move_with_group_analysis(
        &self,
        action: usize,
        analysis: &GoGroupAnalysis<BOARD_CELLS>,
    ) -> bool {
        if self.board[action] != EMPTY {
            return false;
        }

        let (neighbors, neighbor_count) = self.neighbors(action);
        let mut has_liberty_after_move = false;
        let mut captures = false;

        for neighbor in neighbors[..neighbor_count].iter().copied() {
            let neighbor_color = self.board[neighbor];

            if neighbor_color == EMPTY {
                has_liberty_after_move = true;
            } else if neighbor_color == self.to_play {
                let group_id = analysis.group_ids[neighbor];
                debug_assert_ne!(group_id, NO_GROUP);

                if analysis.liberty_counts[group_id] > 1 {
                    has_liberty_after_move = true;
                }
            } else if neighbor_color == -self.to_play {
                let group_id = analysis.group_ids[neighbor];
                debug_assert_ne!(group_id, NO_GROUP);

                if analysis.liberty_counts[group_id] == 1 {
                    captures = true;
                }
            }
        }

        if !has_liberty_after_move && !captures {
            return false;
        }

        if captures {
            return self.checked_point_move(action).is_ok();
        }

        !self.position_history_contains_after_placement(action)
    }

    /// Return the same answer as the fast check, computed the slow way. Tests compare the two.
    #[cfg(test)]
    fn is_legal_point_move_reference(&self, action: usize) -> bool {
        if self.board[action] != EMPTY {
            return false;
        }

        let (neighbors, neighbor_count) = self.neighbors(action);
        let mut has_liberty_after_move = false;
        let mut captures = false;

        for neighbor in neighbors[..neighbor_count].iter().copied() {
            let neighbor_color = self.board[neighbor];

            if neighbor_color == EMPTY {
                has_liberty_after_move = true;
            } else if neighbor_color == self.to_play {
                if self.group_has_liberty_after_filling(&self.board, neighbor, action) {
                    has_liberty_after_move = true;
                }
            } else if neighbor_color == -self.to_play
                && !self.group_has_liberty_after_filling(&self.board, neighbor, action)
            {
                captures = true;
            }
        }

        if !has_liberty_after_move && !captures {
            return false;
        }

        if captures {
            return self.checked_point_move(action).is_ok();
        }

        !self.position_history_contains_after_placement(action)
    }

    /// Return every point that may be played, in increasing order, leaving out the pass.
    ///
    /// This does not look at whether the game has ended; `legal_actions` does.
    ///
    /// ```ignore
    /// let mut game = GoState::<5, 25, 26>::initial(0.5);
    /// assert_eq!(game.legal_point_actions(), (0..25).collect::<Vec<_>>());
    ///
    /// game.step_in_place(12).unwrap();
    /// assert!(!game.legal_point_actions().contains(&12));
    /// ```
    pub(crate) fn legal_point_actions(&self) -> Vec<usize> {
        let analysis = self.analyze_groups();
        let mut legal_actions = Vec::with_capacity(BOARD_CELLS);

        for (action, value) in self.board.iter().enumerate() {
            if *value == EMPTY && self.is_legal_point_move_with_group_analysis(action, &analysis) {
                legal_actions.push(action);
            }
        }

        legal_actions
    }

    /// Return how many points black is ahead by, after komi. Negative if white is ahead.
    ///
    /// It scores the board exactly as it stands, even in the middle of a game.
    ///
    /// ```ignore
    /// let mut game = GoState::<5, 25, 26>::initial(0.5);
    /// assert_eq!(game.black_score_margin(), -0.5); // nobody owns the empty board
    ///
    /// game.step_in_place(12).unwrap();
    /// assert_eq!(game.black_score_margin(), 24.5); // one stone owns all 25 points
    /// ```
    pub(crate) fn black_score_margin(&self) -> f32 {
        self.score_board() as f32 - self.komi
    }

    /// Return black's area minus white's, without komi.
    ///
    /// A player's area is their stones plus the empty regions that touch only their
    /// stones. Regions that touch both colours, or neither, count for nobody.
    ///
    /// ```ignore
    /// let mut game = GoState::<5, 25, 26>::initial(0.5);
    /// game.step_in_place(12).unwrap();
    /// assert_eq!(game.score_board(), 25);
    ///
    /// game.step_in_place(0).unwrap(); // the empty points now touch both colours
    /// assert_eq!(game.score_board(), 0); // one stone each
    /// ```
    fn score_board(&self) -> i32 {
        let mut score = self
            .board
            .iter()
            .map(|&value| match value {
                BLACK => 1,
                WHITE => -1,
                _ => 0,
            })
            .sum();

        let mut seen = [false; BOARD_CELLS];

        for (index, value) in self.board.iter().enumerate() {
            if *value != EMPTY || seen[index] {
                continue;
            }

            let mut region = Vec::new();
            let mut pending = vec![index];
            let mut borders_black = false;
            let mut borders_white = false;
            seen[index] = true;

            while let Some(point) = pending.pop() {
                region.push(point);
                let (neighbors, neighbor_count) = self.neighbors(point);

                for neighbor in neighbors[..neighbor_count].iter().copied() {
                    let neighbor_value = self.board[neighbor];

                    if neighbor_value == EMPTY && !seen[neighbor] {
                        seen[neighbor] = true;
                        pending.push(neighbor);
                    } else if neighbor_value == BLACK {
                        borders_black = true;
                    } else if neighbor_value == WHITE {
                        borders_white = true;
                    }
                }
            }

            if borders_black && !borders_white {
                score += region.len() as i32;
            } else if borders_white && !borders_black {
                score -= region.len() as i32;
            }
        }

        score
    }
}

impl<const BOARD_SIZE: usize, const BOARD_CELLS: usize, const ACTIONS: usize> GameState
    for GoState<BOARD_SIZE, BOARD_CELLS, ACTIONS>
{
    type Error = PyErr;

    fn invalid_input(message: impl Into<String>) -> Self::Error {
        PyValueError::new_err(message.into())
    }

    /// Return whether the game is over, which only two passes in a row can do.
    ///
    /// ```ignore
    /// let mut game = GoState::<5, 25, 26>::initial(0.5);
    /// game.step_in_place(25).unwrap();
    /// assert!(!game.is_terminal());
    ///
    /// game.step_in_place(25).unwrap();
    /// assert!(game.is_terminal());
    /// ```
    fn is_terminal(&self) -> bool {
        self.consecutive_passes >= 2
    }

    /// Return every legal action in increasing order, ending with the pass.
    ///
    /// Empty once the game is over.
    ///
    /// ```ignore
    /// let mut game = GoState::<5, 25, 26>::initial(0.5);
    /// assert_eq!(game.legal_actions(), (0..=25).collect::<Vec<_>>()); // 25 is the pass
    ///
    /// game.step_in_place(25).unwrap();
    /// game.step_in_place(25).unwrap();
    /// assert!(game.legal_actions().is_empty());
    /// ```
    fn legal_actions(&self) -> Vec<usize> {
        if self.is_terminal() {
            return Vec::new();
        }

        let mut legal_actions = self.legal_point_actions();
        legal_actions.push(self.pass_action());

        legal_actions
    }

    /// Return the result for the side to move: 1 for a win, -1 for a loss, 0 for a tie.
    ///
    /// It scores the board as it stands. Self-play relies on this to decide a game that
    /// reached its turn limit.
    ///
    /// ```ignore
    /// let mut game = GoState::<5, 25, 26>::initial(0.5);
    /// game.step_in_place(12).unwrap(); // black now owns the whole board
    /// assert_eq!((game.to_play, game.terminal_value()), (WHITE, -1.0));
    ///
    /// game.step_in_place(25).unwrap(); // white passes
    /// assert_eq!((game.to_play, game.terminal_value()), (BLACK, 1.0));
    /// ```
    fn terminal_value(&self) -> f32 {
        let black_score_margin = self.black_score_margin();

        if black_score_margin == 0.0 {
            0.0
        } else {
            let black_value = if black_score_margin > 0.0 { 1.0 } else { -1.0 };

            black_value * self.to_play as f32
        }
    }

    /// Return the position after really playing `action`; `self` does not change.
    ///
    /// Raises the same errors as `step_in_place`.
    ///
    /// ```ignore
    /// let start = GoState::<5, 25, 26>::initial(0.5);
    /// let next = start.step(12).unwrap();
    /// assert_eq!((start.board[12], next.board[12]), (EMPTY, BLACK));
    /// ```
    fn step(&self, action: usize) -> PyResult<Self> {
        let mut next_state = self.clone();
        next_state.step_in_place(action)?;

        Ok(next_state)
    }

    /// Really play `action`, changing this position.
    ///
    /// Raise `ValueError`, and change nothing, if the game is over, the action does not
    /// exist, or the move is illegal.
    ///
    /// ```ignore
    /// let mut game = GoState::<5, 25, 26>::initial(0.5);
    /// game.step_in_place(12).unwrap();
    /// assert_eq!((game.board[12], game.to_play), (BLACK, WHITE));
    ///
    /// let before = game.clone();
    /// assert!(game.step_in_place(12).is_err()); // occupied
    /// assert_eq!(game, before);
    /// ```
    fn step_in_place(&mut self, action: usize) -> PyResult<()> {
        if self.is_terminal() {
            return Err(PyValueError::new_err("cannot play from a terminal state"));
        }

        if action > self.pass_action() {
            return Err(PyValueError::new_err(format!(
                "action {action} is out of range",
            )));
        }

        if action == self.pass_action() {
            self.history
                .push_committed(self.board, self.board_fingerprint);

            self.to_play = -self.to_play;
            self.consecutive_passes += 1;

            return Ok(());
        }

        let board = self
            .checked_point_move(action)
            .map_err(PointMoveError::into_py_err)?;

        let fingerprint = board_fingerprint(&board);
        self.history.push_committed(board, fingerprint);
        self.board = board;
        self.board_fingerprint = fingerprint;
        self.to_play = -self.to_play;
        self.consecutive_passes = 0;

        Ok(())
    }

    /// Try `action` during a simulation, changing this copy of the position.
    ///
    /// `action` must come from `legal_actions`. Release builds do not check it.
    ///
    /// ```ignore
    /// let mut tried = GoState::<5, 25, 26>::initial(0.5);
    /// let mut played = tried.clone();
    /// tried.step_known_legal_in_place(12).unwrap();
    /// played.step_in_place(12).unwrap();
    /// assert_eq!(tried, played);
    /// ```
    fn step_known_legal_in_place(&mut self, action: usize) -> PyResult<()> {
        debug_assert!(!self.is_terminal());
        debug_assert!(action <= self.pass_action());

        if action == self.pass_action() {
            self.history
                .push_speculative(self.board, self.board_fingerprint);

            self.to_play = -self.to_play;
            self.consecutive_passes += 1;

            return Ok(());
        }

        let board = self.place_stone_and_capture(action);
        debug_assert_eq!(self.checked_point_move(action), Ok(board));
        let fingerprint = board_fingerprint(&board);
        self.history.push_speculative(board, fingerprint);
        self.board = board;
        self.board_fingerprint = fingerprint;
        self.to_play = -self.to_play;
        self.consecutive_passes = 0;

        Ok(())
    }

    /// Return the number of actions: every point, plus the pass.
    fn action_count(&self) -> usize {
        ACTIONS
    }
}

#[cfg(test)]
mod tests;
