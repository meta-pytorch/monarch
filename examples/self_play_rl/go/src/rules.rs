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

use mcts_py::GameState;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

pub(crate) const EMPTY: i8 = 0;
const BLACK: i8 = 1;
const WHITE: i8 = -1;
const GO_MAX_TURNS_PER_BOARD_POINT: usize = 2;
const NO_GROUP: usize = usize::MAX;

/// Return the move count at which self-play adjudicates an unfinished game.
pub(crate) const fn go_max_turns(board_cells: usize) -> usize {
    board_cells.saturating_mul(GO_MAX_TURNS_PER_BOARD_POINT)
}

fn mix_fingerprint(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);

    value ^ (value >> 31)
}

fn board_cell_fingerprint(index: usize, value: i8) -> u64 {
    mix_fingerprint(((index as u64) << 8) | value as u8 as u64)
}

/// Return an order-independent XOR hash of every cell, updatable one cell at a time.
pub(crate) fn board_fingerprint<const BOARD_CELLS: usize>(board: &[i8; BOARD_CELLS]) -> u64 {
    board
        .iter()
        .enumerate()
        .map(|(index, value)| board_cell_fingerprint(index, *value))
        .fold(0, |fingerprint, value| fingerprint ^ value)
}

struct GoGroupAnalysis<const BOARD_CELLS: usize> {
    group_ids: [usize; BOARD_CELLS],
    liberty_counts: [usize; BOARD_CELLS],
}

#[derive(Clone)]
struct GoHistoryEntry<const BOARD_CELLS: usize> {
    position: [i8; BOARD_CELLS],
    fingerprint: u64,
}

/// Oldest-first positions for superko checks and model history.
///
/// Validated steps extend the `Arc`-shared committed prefix. Trusted search
/// steps append to a per-clone speculative suffix, so tree traversal does not
/// copy the committed history.
#[derive(Clone)]
pub(crate) struct GoHistory<const BOARD_CELLS: usize> {
    committed_positions: Arc<Vec<[i8; BOARD_CELLS]>>,
    committed_fingerprints: Arc<Vec<u64>>,
    speculative: Vec<GoHistoryEntry<BOARD_CELLS>>,
}

impl<const BOARD_CELLS: usize> GoHistory<BOARD_CELLS> {
    fn new(positions: Vec<[i8; BOARD_CELLS]>) -> Self {
        let fingerprints = positions.iter().map(board_fingerprint).collect();

        Self {
            committed_positions: Arc::new(positions),
            committed_fingerprints: Arc::new(fingerprints),
            speculative: Vec::new(),
        }
    }

    /// Iterate positions oldest first.
    pub(crate) fn positions(&self) -> impl DoubleEndedIterator<Item = &[i8; BOARD_CELLS]> {
        self.committed_positions
            .iter()
            .chain(self.speculative.iter().map(|entry| &entry.position))
    }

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
    fn into_py_err(self) -> PyErr {
        PyValueError::new_err(match self {
            Self::Occupied => "that point is already occupied",
            Self::Suicide => "suicide is illegal",
            Self::Superko => "that move is illegal due to positional superko",
        })
    }
}

/// One Go position on a `BOARD_SIZE` square board with `ACTIONS = BOARD_CELLS + 1`.
///
/// Cells are black=1, white=-1, empty=0 in row-major order; action
/// `BOARD_CELLS` is pass. Two consecutive passes end the game. `komi` is
/// awarded to white when the final board is scored.
#[derive(Clone)]
pub(crate) struct GoState<const BOARD_SIZE: usize, const BOARD_CELLS: usize, const ACTIONS: usize> {
    pub(crate) board: [i8; BOARD_CELLS],
    pub(crate) to_play: i8,
    pub(crate) consecutive_passes: usize,
    komi: f32,
    board_fingerprint: u64,
    pub(crate) history: GoHistory<BOARD_CELLS>,
}

impl<const BOARD_SIZE: usize, const BOARD_CELLS: usize, const ACTIONS: usize>
    GoState<BOARD_SIZE, BOARD_CELLS, ACTIONS>
{
    /// Build a state from its parts. An empty `history` stands for the current board alone.
    pub(crate) fn new(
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

    /// Return the empty board with black to play.
    pub(crate) fn initial(komi: f32) -> Self {
        Self::new([EMPTY; BOARD_CELLS], BLACK, 0, komi, Vec::new())
    }

    pub(crate) fn pass_action(&self) -> usize {
        BOARD_CELLS
    }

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

    fn position_history_contains(&self, board: &[i8; BOARD_CELLS]) -> bool {
        self.history
            .any_position(board_fingerprint(board), |candidate| candidate == board)
    }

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

    /// Return legal board points in ascending order, excluding pass.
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

    /// Return black's area minus white's, before komi.
    ///
    /// Area is stones plus empty regions that border only one color. Every
    /// stone counts as alive; no dead-stone removal is done.
    pub(crate) fn score_board(&self) -> i32 {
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

    fn is_terminal(&self) -> bool {
        self.consecutive_passes >= 2
    }

    fn legal_actions(&self) -> Vec<usize> {
        if self.is_terminal() {
            return Vec::new();
        }

        let mut legal_actions = self.legal_point_actions();
        legal_actions.push(self.pass_action());

        legal_actions
    }

    fn terminal_value(&self) -> f32 {
        let black_score_margin = self.score_board() as f32 - self.komi;

        if black_score_margin == 0.0 {
            0.0
        } else {
            let black_value = if black_score_margin > 0.0 { 1.0 } else { -1.0 };

            black_value * self.to_play as f32
        }
    }

    fn step(&self, action: usize) -> PyResult<Self> {
        let mut next_state = self.clone();
        next_state.step_in_place(action)?;

        Ok(next_state)
    }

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

    fn action_count(&self) -> usize {
        ACTIONS
    }
}

/// The fields of a Python `self_play_rl.go.game.GoState`, read by attribute name.
#[derive(FromPyObject)]
pub(crate) struct PythonGoState {
    board: Vec<i8>,
    to_play: i8,
    consecutive_passes: usize,
    position_history: Vec<Vec<i8>>,
}

impl PythonGoState {
    /// Convert to a native state, raising `ValueError` when a board has the wrong cell count.
    pub(crate) fn into_state<
        const BOARD_SIZE: usize,
        const BOARD_CELLS: usize,
        const ACTIONS: usize,
    >(
        self,
        komi: f32,
    ) -> PyResult<GoState<BOARD_SIZE, BOARD_CELLS, ACTIONS>> {
        let board = board_cells(self.board)?;

        let history = self
            .position_history
            .into_iter()
            .map(board_cells)
            .collect::<PyResult<_>>()?;

        Ok(GoState::new(
            board,
            self.to_play,
            self.consecutive_passes,
            komi,
            history,
        ))
    }
}

fn board_cells<const BOARD_CELLS: usize>(board: Vec<i8>) -> PyResult<[i8; BOARD_CELLS]> {
    let len = board.len();

    board.try_into().map_err(|_| {
        PyValueError::new_err(format!(
            "expected board with {BOARD_CELLS} cells, got {len}"
        ))
    })
}

#[cfg(test)]
mod tests;
