/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Chess positions with repetition history, as the MCTS game state.

use std::sync::Arc;

use cozy_chess::Board;
use cozy_chess::Color;
use cozy_chess::GameStatus;
use cozy_chess::Move;
use mcts::GameState;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::actions::CHESS_ACTION_COUNT;
use crate::actions::action_to_move;
use crate::actions::conventional_move;
use crate::actions::cozy_move;
use crate::actions::move_to_action;

/// Every position of one game, oldest first, ending with the current one.
///
/// Cloning is cheap: moves that were really played are shared between clones, and
/// moves tried during one search simulation are kept in a separate list. So the
/// search can copy a position many times without copying the whole game.
#[derive(Clone)]
pub(crate) struct ChessHistory {
    committed_positions: Arc<Vec<Board>>,
    speculative_positions: Vec<Board>,
}

impl ChessHistory {
    /// Start a history from positions that were really played, oldest first.
    fn new(positions: Vec<Board>) -> Self {
        Self {
            committed_positions: Arc::new(positions),
            speculative_positions: Vec::new(),
        }
    }

    /// Count how often `position` has occurred, ignoring the move clocks.
    ///
    /// Two positions are the same if the pieces, side to move, castling rights, and
    /// possible en passant captures match.
    ///
    /// ```ignore
    /// let state = play(&["g1f3", "g8f6", "f3g1", "f6g8"]);
    /// assert_eq!(state.history.occurrences(&Board::default()), 2);
    /// ```
    fn occurrences(&self, position: &Board) -> usize {
        self.positions()
            .filter(|candidate| candidate.same_position(position))
            .count()
    }

    /// Add a position that was really played.
    ///
    /// Any positions tried during a simulation become part of the game too.
    ///
    /// ```ignore
    /// let mut history = ChessHistory::new(vec![Board::default()]);
    /// history.push_speculative(Board::default());
    /// history.push_committed(Board::default());
    /// assert_eq!(history.committed_positions.len(), 3);
    /// ```
    fn push_committed(&mut self, position: Board) {
        let speculative_positions = std::mem::take(&mut self.speculative_positions);
        let committed_positions = Arc::make_mut(&mut self.committed_positions);
        committed_positions.extend(speculative_positions);
        committed_positions.push(position);
    }

    /// Add a position tried during one simulation, without touching the shared game.
    fn push_speculative(&mut self, position: Board) {
        self.speculative_positions.push(position);
    }

    /// Iterate every position, oldest first, including those tried in a simulation.
    ///
    /// ```ignore
    /// let state = play(&["e2e4", "e7e5"]);
    /// assert_eq!(state.history.positions().count(), 3);
    /// assert_eq!(state.history.positions().next(), Some(&Board::default()));
    /// ```
    pub(crate) fn positions(&self) -> impl DoubleEndedIterator<Item = &Board> {
        self.committed_positions
            .iter()
            .chain(self.speculative_positions.iter())
    }
}

/// A chess position and the game that led to it.
///
/// The history is needed for repetition draws and for the network, which sees the
/// last eight positions.
///
/// Example, from this module's tests, where `play` starts at the initial position:
///
/// ```ignore
/// let state = play(&["f2f3", "e7e5", "g2g4", "d8h4"]); // fool's mate
/// assert!(state.is_terminal());
/// assert_eq!(state.player(), 1); // white is to move
/// assert_eq!(state.terminal_value(), -1.0); // and has lost
/// ```
#[derive(Clone)]
pub(crate) struct ChessState {
    pub(crate) board: Board,
    pub(crate) history: ChessHistory,
    repetition_draw: bool,
}

impl ChessState {
    /// Return the standard starting position.
    ///
    /// ```ignore
    /// assert_eq!(ChessState::initial().board, Board::default());
    /// ```
    pub(crate) fn initial() -> Self {
        Self::from_board(Board::default())
    }

    /// Return the position described by a FEN; raise `ValueError` if it is invalid.
    ///
    /// A FEN says nothing about earlier positions, so repetition counting starts here.
    ///
    /// ```ignore
    /// let state = ChessState::from_fen("4k3/8/8/8/8/8/8/4K2R b K - 0 1").unwrap();
    /// assert_eq!(state.player(), -1);
    /// assert_eq!(state.history.positions().count(), 1);
    /// ```
    pub(crate) fn from_fen(fen: &str) -> PyResult<Self> {
        let board = fen.parse::<Board>().map_err(|error| {
            PyValueError::new_err(format!("invalid chess position {fen:?}: {error}"))
        })?;

        Ok(Self::from_board(board))
    }

    /// Return `board` as the first position of a game.
    fn from_board(board: Board) -> Self {
        Self {
            history: ChessHistory::new(vec![board.clone()]),
            board,
            repetition_draw: false,
        }
    }

    /// Return 1 if white is to move, or -1 if black is.
    ///
    /// ```ignore
    /// assert_eq!(ChessState::initial().player(), 1);
    /// assert_eq!(play(&["e2e4"]).player(), -1);
    /// ```
    pub(crate) fn player(&self) -> i8 {
        match self.board.side_to_move() {
            Color::White => 1,
            Color::Black => -1,
        }
    }

    /// Return the action number of a UCI move such as `e2e4` or `a7a8q`.
    ///
    /// Raise `ValueError` if the text is not a move or the move is illegal here.
    /// `action_to_uci` is the inverse.
    ///
    /// ```ignore
    /// let start = ChessState::initial();
    /// assert_eq!(start.uci_to_action("e2e4").unwrap(), 877);
    /// assert!(start.uci_to_action("e2e5").is_err());
    /// ```
    pub(crate) fn uci_to_action(&self, uci: &str) -> PyResult<usize> {
        let chess_move = uci.parse::<Move>().map_err(|error| {
            PyValueError::new_err(format!("invalid UCI chess move {uci:?}: {error}"))
        })?;

        move_to_action(&self.board, cozy_move(&self.board, chess_move))
            .filter(|action| self.legal_actions().contains(action))
            .ok_or_else(|| {
                PyValueError::new_err(format!("UCI move {uci:?} is illegal in {}", self.board))
            })
    }

    /// Return an action as a UCI move; raise `ValueError` if it is illegal here.
    ///
    /// Castling is written as the king's move, for example `e1g1`.
    ///
    /// ```ignore
    /// assert_eq!(ChessState::initial().action_to_uci(877).unwrap(), "e2e4");
    ///
    /// let state = ChessState::from_fen("4k3/8/8/8/8/8/8/4K2R w K - 0 1").unwrap();
    /// let castle = state.uci_to_action("e1g1").unwrap();
    /// assert_eq!(state.action_to_uci(castle).unwrap(), "e1g1");
    /// ```
    pub(crate) fn action_to_uci(&self, action: usize) -> PyResult<String> {
        if !self.legal_actions().contains(&action) {
            return Err(PyValueError::new_err(format!(
                "action {action} is illegal in {}",
                self.board
            )));
        }

        Ok(conventional_move(&self.board, action_to_move(&self.board, action)?).to_string())
    }

    /// Play `action` on this position and update the repetition draw.
    ///
    /// - `known_legal` skips the legality check. Set it only for an action taken from
    ///   `legal_actions`; otherwise the board can become invalid.
    /// - `committed` says whether the move was really played or only tried by the search.
    ///
    /// An illegal action raises `ValueError` and changes nothing.
    ///
    /// ```ignore
    /// let mut state = ChessState::initial();
    /// state.play_action(877, false, true).unwrap(); // e2e4, really played
    /// state.play_action(877, true, false).unwrap(); // e7e5, only tried
    /// assert_eq!(state.history.committed_positions.len(), 2);
    /// assert_eq!(state.history.speculative_positions.len(), 1);
    /// ```
    fn play_action(&mut self, action: usize, known_legal: bool, committed: bool) -> PyResult<()> {
        let chess_move = action_to_move(&self.board, action)?;

        if known_legal {
            self.board.play_unchecked(chess_move);
        } else {
            self.board.try_play(chess_move).map_err(|_| {
                PyValueError::new_err(format!("action {action} is illegal in {}", self.board))
            })?;
        }

        self.repetition_draw = self.history.occurrences(&self.board) >= 2;

        if committed {
            self.history.push_committed(self.board.clone());
        } else {
            self.history.push_speculative(self.board.clone());
        }

        Ok(())
    }
}

impl GameState for ChessState {
    type Error = PyErr;

    fn invalid_input(message: impl Into<String>) -> Self::Error {
        PyValueError::new_err(message.into())
    }

    /// Return whether the game is over.
    ///
    /// It ends by checkmate, stalemate, the 50-move rule, or when a position occurs
    /// for the third time.
    ///
    /// Insufficient material does not end it: two bare kings play on until one of
    /// those rules applies or self-play reaches its move limit.
    ///
    /// ```ignore
    /// assert!(!ChessState::initial().is_terminal());
    ///
    /// let stalemate = ChessState::from_fen("7k/5Q2/6K1/8/8/8/8/8 b - - 0 1").unwrap();
    /// assert!(stalemate.is_terminal());
    ///
    /// let bare_kings = ChessState::from_fen("8/8/4k3/8/8/4K3/8/8 w - - 0 1").unwrap();
    /// assert!(!bare_kings.is_terminal());
    /// ```
    fn is_terminal(&self) -> bool {
        self.repetition_draw || self.board.status() != GameStatus::Ongoing
    }

    /// Return every legal move as an action number, in increasing order.
    ///
    /// Empty after checkmate, stalemate, or a repetition draw. After a 50-move draw
    /// the list is not empty, so use `is_terminal` to ask whether the game is over.
    ///
    /// ```ignore
    /// let start = ChessState::initial();
    /// let actions = start.legal_actions();
    /// assert_eq!(actions.len(), 20);
    /// assert_eq!(actions[..4], [129, 136, 494, 501]); // b1c3, b1a3, g1h3, g1f3
    ///
    /// let mated = play(&["f2f3", "e7e5", "g2g4", "d8h4"]);
    /// assert!(mated.legal_actions().is_empty());
    /// ```
    fn legal_actions(&self) -> Vec<usize> {
        if self.repetition_draw {
            return Vec::new();
        }

        let mut actions = Vec::new();

        self.board.generate_moves(|moves| {
            actions.extend(moves.into_iter().map(|chess_move| {
                move_to_action(&self.board, chess_move)
                    .expect("every legal chess move must have an action")
            }));

            false
        });

        actions.sort_unstable();

        actions
    }

    /// Return the result for the side to move: -1 if checkmated, 0 for a draw.
    ///
    /// It is never 1, because the player who gives checkmate is not the one to move.
    /// A game that is not over also gives 0, so check `is_terminal` first. Self-play
    /// relies on this to score a game cut off at its move limit as a draw.
    ///
    /// ```ignore
    /// let mated = play(&["f2f3", "e7e5", "g2g4", "d8h4"]);
    /// assert_eq!(mated.terminal_value(), -1.0);
    ///
    /// let stalemate = ChessState::from_fen("7k/5Q2/6K1/8/8/8/8/8 b - - 0 1").unwrap();
    /// assert_eq!(stalemate.terminal_value(), 0.0);
    /// ```
    fn terminal_value(&self) -> f32 {
        if self.repetition_draw {
            return 0.0;
        }

        match self.board.status() {
            GameStatus::Won => -1.0,
            GameStatus::Drawn | GameStatus::Ongoing => 0.0,
        }
    }

    /// Return the position after really playing `action`; `self` does not change.
    ///
    /// An illegal action raises `ValueError`.
    ///
    /// ```ignore
    /// let start = ChessState::initial();
    /// let next = start.step(877).unwrap(); // e2e4
    /// assert_eq!((start.player(), next.player()), (1, -1));
    /// assert!(start.step(0).is_err()); // a1a2 is blocked by a pawn
    /// ```
    fn step(&self, action: usize) -> PyResult<Self> {
        let mut next = self.clone();
        next.play_action(action, false, true)?;

        Ok(next)
    }

    /// Try `action` during a simulation, changing this copy of the position.
    ///
    /// `action` must come from `legal_actions`; legality is not checked again.
    ///
    /// ```ignore
    /// let mut state = ChessState::initial();
    /// state.step_known_legal_in_place(877).unwrap(); // e2e4
    /// assert_eq!(state.player(), -1);
    /// ```
    fn step_known_legal_in_place(&mut self, action: usize) -> PyResult<()> {
        self.play_action(action, true, false)
    }

    /// Return the size of the action space, 4,672.
    fn action_count(&self) -> usize {
        CHESS_ACTION_COUNT
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeSet;

    use super::*;

    /// Return the action of a UCI move in `state`; panic if it has none.
    fn action_for_move(state: &ChessState, uci: &str) -> usize {
        let chess_move = uci.parse::<Move>().expect("test move must parse");

        move_to_action(&state.board, chess_move).expect("test move must map to an action")
    }

    /// Play UCI moves from the initial position.
    pub(crate) fn play(moves: &[&str]) -> ChessState {
        moves.iter().fold(ChessState::initial(), |state, uci| {
            let action = action_for_move(&state, uci);

            state.step(action).expect("test move must be legal")
        })
    }

    #[test]
    fn initial_position_has_twenty_distinct_actions() {
        let actions = ChessState::initial().legal_actions();

        assert_eq!(
            actions.len(),
            20,
            "initial chess position has 20 legal moves"
        );

        assert_eq!(
            actions.iter().copied().collect::<BTreeSet<_>>().len(),
            actions.len(),
            "initial legal actions must be distinct",
        );
    }

    #[test]
    fn fools_mate_is_a_loss_for_the_side_to_move() {
        let state = play(&["f2f3", "e7e5", "g2g4", "d8h4"]);
        assert!(state.is_terminal(), "Fool's mate must end the game");

        assert_eq!(
            state.terminal_value(),
            -1.0,
            "the checkmated side to move must receive -1",
        );
    }

    #[test]
    fn third_position_occurrence_is_a_draw() {
        let moves = [
            "g1f3", "g8f6", "f3g1", "f6g8", "g1f3", "g8f6", "f3g1", "f6g8",
        ];

        let before_third = play(&moves[..7]);

        assert!(
            !before_third.is_terminal(),
            "a position seen twice must not end the game",
        );

        let state = play(&moves);

        assert!(
            state.is_terminal(),
            "threefold repetition must end the game"
        );

        assert_eq!(
            state.terminal_value(),
            0.0,
            "threefold repetition is a draw"
        );

        assert!(
            state.legal_actions().is_empty(),
            "a repetition draw has no legal actions",
        );
    }

    #[test]
    fn example_occurrences() {
        let state = play(&["g1f3", "g8f6", "f3g1", "f6g8"]);
        assert_eq!(state.history.occurrences(&Board::default()), 2);
    }

    #[test]
    fn example_push_committed() {
        let mut history = ChessHistory::new(vec![Board::default()]);
        history.push_speculative(Board::default());
        history.push_committed(Board::default());
        assert_eq!(history.committed_positions.len(), 3);
    }

    #[test]
    fn example_positions() {
        let state = play(&["e2e4", "e7e5"]);
        assert_eq!(state.history.positions().count(), 3);
        assert_eq!(state.history.positions().next(), Some(&Board::default()));
    }

    #[test]
    fn example_chess_state() {
        let state = play(&["f2f3", "e7e5", "g2g4", "d8h4"]); // fool's mate
        assert!(state.is_terminal());
        assert_eq!(state.player(), 1); // white is to move
        assert_eq!(state.terminal_value(), -1.0); // and has lost
    }

    #[test]
    fn example_initial() {
        assert_eq!(ChessState::initial().board, Board::default());
    }

    #[test]
    fn example_from_fen() {
        let state = ChessState::from_fen("4k3/8/8/8/8/8/8/4K2R b K - 0 1").unwrap();
        assert_eq!(state.player(), -1);
        assert_eq!(state.history.positions().count(), 1);
    }

    #[test]
    fn example_player() {
        assert_eq!(ChessState::initial().player(), 1);
        assert_eq!(play(&["e2e4"]).player(), -1);
    }

    #[test]
    fn example_uci_to_action() {
        let start = ChessState::initial();
        assert_eq!(start.uci_to_action("e2e4").unwrap(), 877);
        assert!(start.uci_to_action("e2e5").is_err());
    }

    #[test]
    fn example_action_to_uci() {
        assert_eq!(ChessState::initial().action_to_uci(877).unwrap(), "e2e4");

        let state = ChessState::from_fen("4k3/8/8/8/8/8/8/4K2R w K - 0 1").unwrap();
        let castle = state.uci_to_action("e1g1").unwrap();
        assert_eq!(state.action_to_uci(castle).unwrap(), "e1g1");
    }

    #[test]
    fn example_play_action() {
        let mut state = ChessState::initial();
        state.play_action(877, false, true).unwrap(); // e2e4, really played
        state.play_action(877, true, false).unwrap(); // e7e5, only tried
        assert_eq!(state.history.committed_positions.len(), 2);
        assert_eq!(state.history.speculative_positions.len(), 1);
    }

    #[test]
    fn example_is_terminal() {
        assert!(!ChessState::initial().is_terminal());

        let stalemate = ChessState::from_fen("7k/5Q2/6K1/8/8/8/8/8 b - - 0 1").unwrap();
        assert!(stalemate.is_terminal());

        let bare_kings = ChessState::from_fen("8/8/4k3/8/8/4K3/8/8 w - - 0 1").unwrap();
        assert!(!bare_kings.is_terminal());
    }

    #[test]
    fn example_legal_actions() {
        let start = ChessState::initial();
        let actions = start.legal_actions();
        assert_eq!(actions.len(), 20);
        assert_eq!(actions[..4], [129, 136, 494, 501]); // b1c3, b1a3, g1h3, g1f3

        let mated = play(&["f2f3", "e7e5", "g2g4", "d8h4"]);
        assert!(mated.legal_actions().is_empty());
    }

    #[test]
    fn example_terminal_value() {
        let mated = play(&["f2f3", "e7e5", "g2g4", "d8h4"]);
        assert_eq!(mated.terminal_value(), -1.0);

        let stalemate = ChessState::from_fen("7k/5Q2/6K1/8/8/8/8/8 b - - 0 1").unwrap();
        assert_eq!(stalemate.terminal_value(), 0.0);
    }

    #[test]
    fn example_step() {
        let start = ChessState::initial();
        let next = start.step(877).unwrap(); // e2e4
        assert_eq!((start.player(), next.player()), (1, -1));
        assert!(start.step(0).is_err()); // a1a2 is blocked by a pawn
    }

    #[test]
    fn example_step_known_legal_in_place() {
        let mut state = ChessState::initial();
        state.step_known_legal_in_place(877).unwrap(); // e2e4
        assert_eq!(state.player(), -1);
    }
}
