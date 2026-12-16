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
use mcts_py::GameState;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::actions::CHESS_ACTION_COUNT;
use crate::actions::action_to_move;
use crate::actions::move_to_action;

/// Every position of a game, oldest first, ending with the current position.
///
/// Played moves are shared between search-tree clones through an `Arc`.
/// Moves made during one simulation are kept in a separate list, so
/// expanding a leaf does not copy the shared prefix.
#[derive(Clone)]
pub(crate) struct ChessHistory {
    committed_positions: Arc<Vec<Board>>,
    speculative_positions: Vec<Board>,
}

impl ChessHistory {
    fn new(positions: Vec<Board>) -> Self {
        Self {
            committed_positions: Arc::new(positions),
            speculative_positions: Vec::new(),
        }
    }

    fn occurrences(&self, position: &Board) -> usize {
        self.positions()
            .filter(|candidate| candidate.same_position(position))
            .count()
    }

    fn push_committed(&mut self, position: Board) {
        let speculative_positions = std::mem::take(&mut self.speculative_positions);
        let committed_positions = Arc::make_mut(&mut self.committed_positions);
        committed_positions.extend(speculative_positions);
        committed_positions.push(position);
    }

    fn push_speculative(&mut self, position: Board) {
        self.speculative_positions.push(position);
    }

    /// Iterate every position, oldest first.
    pub(crate) fn positions(&self) -> impl DoubleEndedIterator<Item = &Board> {
        self.committed_positions
            .iter()
            .chain(self.speculative_positions.iter())
    }
}

/// A chess position plus the history needed for repetition draws and network input.
#[derive(Clone)]
pub(crate) struct ChessState {
    pub(crate) board: Board,
    pub(crate) history: ChessHistory,
    repetition_draw: bool,
}

impl ChessState {
    /// Return the standard starting position with a one-position history.
    pub(crate) fn initial() -> Self {
        let board = Board::default();

        Self {
            history: ChessHistory::new(vec![board.clone()]),
            board,
            repetition_draw: false,
        }
    }

    /// Return 1 when white is to move and -1 when black is to move.
    pub(crate) fn player(&self) -> i8 {
        match self.board.side_to_move() {
            Color::White => 1,
            Color::Black => -1,
        }
    }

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

    /// Checkmate, stalemate, insufficient material, the 50-move rule, or a third repetition.
    fn is_terminal(&self) -> bool {
        self.repetition_draw || self.board.status() != GameStatus::Ongoing
    }

    /// Return sorted action indices of every legal move; empty after a repetition draw.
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

    /// Return -1 for the checkmated side to move and 0 for draws.
    fn terminal_value(&self) -> f32 {
        if self.repetition_draw {
            return 0.0;
        }

        match self.board.status() {
            GameStatus::Won => -1.0,
            GameStatus::Drawn | GameStatus::Ongoing => 0.0,
        }
    }

    fn step(&self, action: usize) -> PyResult<Self> {
        let mut next = self.clone();
        next.play_action(action, false, true)?;

        Ok(next)
    }

    fn step_known_legal_in_place(&mut self, action: usize) -> PyResult<()> {
        self.play_action(action, true, false)
    }

    fn action_count(&self) -> usize {
        CHESS_ACTION_COUNT
    }
}

/// Parse a non-empty FEN history, oldest first, into a state at its last position.
///
/// Raise `ValueError` for an empty history or an invalid FEN. The positions are
/// not checked to be reachable from each other.
pub(crate) fn parse_chess_state(position_history: &[String]) -> PyResult<ChessState> {
    let positions = position_history
        .iter()
        .enumerate()
        .map(|(index, position)| {
            position.parse::<Board>().map_err(|error| {
                PyValueError::new_err(format!(
                    "invalid chess position at history index {index}: {error}",
                ))
            })
        })
        .collect::<PyResult<Vec<_>>>()?;

    let Some(board) = positions.last().cloned() else {
        return Err(PyValueError::new_err(
            "chess position history must not be empty",
        ));
    };

    let history = ChessHistory::new(positions);
    let repetition_draw = history.occurrences(&board) >= 3;

    Ok(ChessState {
        board,
        history,
        repetition_draw,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeSet;

    use cozy_chess::Move;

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
}
