/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Network input planes, shared by training records and self-play inference.
//!
//! A position is `CHESS_INPUT_PLANES` int8 planes of 8x8 cells, seen from the
//! side to move. For each of the last `CHESS_HISTORY_LENGTH` positions (newest
//! first, zero-padded) there are 14 planes: 6 piece planes for the side to
//! move, 6 for the opponent, and 2 repetition planes (seen once before, seen
//! twice before). Seven planes follow: black-to-move, ply count (clipped to
//! 100), four castling rights, and the halfmove clock. Python divides the two
//! clock planes by 100 in `chess.game.normalize_chess_planes`.

use cozy_chess::Color;
use cozy_chess::Piece;
use mcts::GameState;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use rand::seq::IndexedRandom;

use crate::state::ChessState;

pub(crate) const CHESS_INPUT_PLANES: usize = CHESS_HISTORY_LENGTH * 14 + 7;
/// Length of one encoded position in int8 cells.
pub(crate) const CHESS_ENCODED_LEN: usize = CHESS_INPUT_PLANES * CHESS_BOARD_CELLS;

const CHESS_HISTORY_LENGTH: usize = 8;
const CHESS_BOARD_CELLS: usize = 64;
/// Moves after which `encode_random_positions` starts a new game.
const RANDOM_GAME_MOVES: usize = 200;
const CHESS_COLOR_PLANE: usize = CHESS_HISTORY_LENGTH * 14;
/// Ply-count plane, stored as an integer clipped to 100.
pub(crate) const CHESS_MOVE_COUNT_PLANE: usize = CHESS_COLOR_PLANE + 1;
const CHESS_CURRENT_KINGSIDE_PLANE: usize = CHESS_COLOR_PLANE + 2;
const CHESS_CURRENT_QUEENSIDE_PLANE: usize = CHESS_COLOR_PLANE + 3;
const CHESS_OPPONENT_KINGSIDE_PLANE: usize = CHESS_COLOR_PLANE + 4;
const CHESS_OPPONENT_QUEENSIDE_PLANE: usize = CHESS_COLOR_PLANE + 5;
/// Halfmove-clock plane, stored as an integer (at most 100 in a non-terminal position).
pub(crate) const CHESS_HALFMOVE_PLANE: usize = CHESS_COLOR_PLANE + 6;

const PIECES: [Piece; 6] = [
    Piece::Pawn,
    Piece::Knight,
    Piece::Bishop,
    Piece::Rook,
    Piece::Queen,
    Piece::King,
];

/// Set all 64 cells of one plane to `value`.
///
/// ```ignore
/// let mut encoded = [0; CHESS_ENCODED_LEN];
/// fill_chess_plane(&mut encoded, 1, 7);
/// assert_eq!((encoded[63], encoded[64], encoded[127], encoded[128]), (0, 7, 7, 0));
/// ```
fn fill_chess_plane(encoded: &mut [i8; CHESS_ENCODED_LEN], plane: usize, value: i8) {
    encoded[plane * CHESS_BOARD_CELLS..(plane + 1) * CHESS_BOARD_CELLS].fill(value);
}

/// Encode a position as the network's input planes.
///
/// The board is seen from the side to move, whose pieces always fill the first six
/// planes. The module docs list every plane.
///
/// ```ignore
/// let encoded = encode_chess_state(&ChessState::initial());
/// assert_eq!(encoded[8..16], [1; 8]); // plane 0: the mover's pawns, on rank 2
/// assert_eq!(encoded[5 * 64 + 4], 1); // plane 5: the mover's king, on e1
/// ```
pub(crate) fn encode_chess_state(state: &ChessState) -> [i8; CHESS_ENCODED_LEN] {
    let mut encoded = [0; CHESS_ENCODED_LEN];
    let perspective = state.board.side_to_move();

    {
        let positions = state.history.positions().collect::<Vec<_>>();

        for (history_offset, position_index) in (0..positions.len())
            .rev()
            .take(CHESS_HISTORY_LENGTH)
            .enumerate()
        {
            let position = positions[position_index];

            for (color_offset, color) in [perspective, !perspective].into_iter().enumerate() {
                for (piece_offset, piece) in PIECES.into_iter().enumerate() {
                    let plane = history_offset * 14 + color_offset * PIECES.len() + piece_offset;

                    for square in position.colored_pieces(color, piece) {
                        let relative_square = square.relative_to(perspective) as usize;
                        encoded[plane * CHESS_BOARD_CELLS + relative_square] = 1;
                    }
                }
            }

            let previous_occurrences = positions[..position_index]
                .iter()
                .filter(|candidate| candidate.same_position(position))
                .count();

            if previous_occurrences >= 1 {
                fill_chess_plane(&mut encoded, history_offset * 14 + 12, 1);
            }

            if previous_occurrences >= 2 {
                fill_chess_plane(&mut encoded, history_offset * 14 + 13, 1);
            }
        }
    }

    if perspective == Color::Black {
        fill_chess_plane(&mut encoded, CHESS_COLOR_PLANE, 1);
    }

    {
        let move_count = usize::from(state.board.fullmove_number().saturating_sub(1)) * 2
            + usize::from(perspective == Color::Black);

        fill_chess_plane(
            &mut encoded,
            CHESS_MOVE_COUNT_PLANE,
            move_count.min(100) as i8,
        );
    }

    {
        let current_rights = state.board.castle_rights(perspective);
        let opponent_rights = state.board.castle_rights(!perspective);

        if current_rights.short.is_some() {
            fill_chess_plane(&mut encoded, CHESS_CURRENT_KINGSIDE_PLANE, 1);
        }

        if current_rights.long.is_some() {
            fill_chess_plane(&mut encoded, CHESS_CURRENT_QUEENSIDE_PLANE, 1);
        }

        if opponent_rights.short.is_some() {
            fill_chess_plane(&mut encoded, CHESS_OPPONENT_KINGSIDE_PLANE, 1);
        }

        if opponent_rights.long.is_some() {
            fill_chess_plane(&mut encoded, CHESS_OPPONENT_QUEENSIDE_PLANE, 1);
        }
    }

    fill_chess_plane(
        &mut encoded,
        CHESS_HALFMOVE_PLANE,
        state.board.halfmove_clock() as i8,
    );

    encoded
}

/// Encode `count` positions from random games, for calibrating FP8 inference.
///
/// Moves are chosen uniformly. Every position after a move is recorded, so the
/// starting position never is. A new game starts when one ends or after 200 moves.
/// The same `seed` always gives the same bytes: one int8 cell per plane and square,
/// position after position.
///
/// ```python
/// >>> positions = encode_random_positions(3, seed=0)
/// >>> len(positions) == 3 * CHESS_INPUT_PLANES * 64
/// True
/// >>> positions == encode_random_positions(3, seed=0)
/// True
/// ```
#[pyfunction]
pub(crate) fn encode_random_positions(
    py: Python<'_>,
    count: usize,
    seed: u64,
) -> PyResult<Py<PyBytes>> {
    let encoded = py.detach(|| -> PyResult<Vec<u8>> {
        let mut rng = mcts::seeded_rng(seed);
        let mut encoded = Vec::with_capacity(count * CHESS_ENCODED_LEN);
        let mut state = ChessState::initial();
        let mut moves = 0;

        for _ in 0..count {
            if state.is_terminal() || moves == RANDOM_GAME_MOVES {
                state = ChessState::initial();
                moves = 0;
            }

            let actions = state.legal_actions();

            let action = actions
                .choose(&mut rng)
                .expect("a non-terminal position should have a legal move");

            state = state.step(*action)?;
            moves += 1;
            encoded.extend(encode_chess_state(&state).map(|value| value as u8));
        }

        Ok(encoded)
    })?;

    Ok(PyBytes::new(py, &encoded).unbind())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::tests::play;

    fn plane_sum(encoded: &[i8; CHESS_ENCODED_LEN], plane: usize) -> i32 {
        encoded[plane * CHESS_BOARD_CELLS..(plane + 1) * CHESS_BOARD_CELLS]
            .iter()
            .map(|value| i32::from(*value))
            .sum()
    }

    #[test]
    fn initial_position_uses_self_play_rl_chess_planes() {
        let encoded = encode_chess_state(&ChessState::initial());
        assert_eq!(plane_sum(&encoded, 0), 8, "white has eight pawns");
        assert_eq!(plane_sum(&encoded, 5), 1, "white has one king");
        assert_eq!(plane_sum(&encoded, 6), 8, "black has eight pawns");
        assert_eq!(plane_sum(&encoded, 11), 1, "black has one king");

        assert_eq!(
            plane_sum(&encoded, 14),
            0,
            "missing history positions must be zero padded",
        );

        assert_eq!(
            plane_sum(&encoded, CHESS_COLOR_PLANE),
            0,
            "white-to-move color plane must be zero",
        );

        assert_eq!(
            plane_sum(&encoded, CHESS_MOVE_COUNT_PLANE),
            0,
            "the initial position has no completed moves",
        );

        for plane in [
            CHESS_CURRENT_KINGSIDE_PLANE,
            CHESS_CURRENT_QUEENSIDE_PLANE,
            CHESS_OPPONENT_KINGSIDE_PLANE,
            CHESS_OPPONENT_QUEENSIDE_PLANE,
        ] {
            assert_eq!(
                plane_sum(&encoded, plane),
                CHESS_BOARD_CELLS as i32,
                "both players initially have both castling rights",
            );
        }

        assert_eq!(plane_sum(&encoded, CHESS_HALFMOVE_PLANE), 0);
    }

    #[test]
    fn encoding_is_relative_to_the_player_to_move() {
        let encoded = encode_chess_state(&play(&["g1f3"]));

        assert_eq!(
            plane_sum(&encoded, CHESS_COLOR_PLANE),
            CHESS_BOARD_CELLS as i32,
            "black-to-move color plane must be one",
        );

        assert_eq!(
            plane_sum(&encoded, 0),
            8,
            "the side to move must occupy the first piece planes",
        );

        assert_eq!(
            plane_sum(&encoded, 14),
            8,
            "the prior position must be retained in the second history slice",
        );

        assert_eq!(
            plane_sum(&encoded, CHESS_HALFMOVE_PLANE),
            CHESS_BOARD_CELLS as i32,
            "a non-pawn move increments the halfmove clock",
        );

        assert_eq!(
            plane_sum(&encoded, CHESS_MOVE_COUNT_PLANE),
            CHESS_BOARD_CELLS as i32,
            "one move has been played",
        );
    }

    #[test]
    fn example_fill_chess_plane() {
        let mut encoded = [0; CHESS_ENCODED_LEN];
        fill_chess_plane(&mut encoded, 1, 7);
        assert_eq!(
            (encoded[63], encoded[64], encoded[127], encoded[128]),
            (0, 7, 7, 0)
        );
    }

    #[test]
    fn example_encode_chess_state() {
        let encoded = encode_chess_state(&ChessState::initial());
        assert_eq!(encoded[8..16], [1; 8]); // plane 0: the mover's pawns, on rank 2
        assert_eq!(encoded[5 * 64 + 4], 1); // plane 5: the mover's king, on e1
    }
}
