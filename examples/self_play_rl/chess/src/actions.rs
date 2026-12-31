/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! 8x8x73 chess move encoding.
//!
//! An action is `from_square * 73 + plane`, with both squares seen from the
//! side to move (rank 1 is always that side's back rank). Planes 0..56 are
//! queen-like moves (8 directions times distances 1..=7), planes 56..64 are
//! knight jumps, and planes 64..73 are underpromotions (3 directions times
//! knight, bishop, or rook). Queen promotions use the queen-move planes.
//! Castling is encoded as the king's two-square move, not cozy-chess's
//! king-takes-rook form.

use cozy_chess::Board;
use cozy_chess::File;
use cozy_chess::Move;
use cozy_chess::Piece;
use cozy_chess::Rank;
use cozy_chess::Square;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

/// Width of the policy vector: 64 source squares times 73 move planes.
pub(crate) const CHESS_ACTION_COUNT: usize = 64 * PLANES_PER_SQUARE;

const PLANES_PER_SQUARE: usize = 73;
const QUEEN_MOVE_PLANES: usize = 56;
const KNIGHT_MOVE_PLANES: usize = 8;
const UNDERPROMOTION_PLANE_START: usize = QUEEN_MOVE_PLANES + KNIGHT_MOVE_PLANES;

const QUEEN_DIRECTIONS: [(i8, i8); 8] = [
    (0, 1),
    (1, 1),
    (1, 0),
    (1, -1),
    (0, -1),
    (-1, -1),
    (-1, 0),
    (-1, 1),
];

const KNIGHT_OFFSETS: [(i8, i8); 8] = [
    (1, 2),
    (2, 1),
    (2, -1),
    (1, -2),
    (-1, -2),
    (-2, -1),
    (-2, 1),
    (-1, 2),
];

const UNDERPROMOTIONS: [Piece; 3] = [Piece::Knight, Piece::Bishop, Piece::Rook];

/// Turn cozy-chess castling (king takes own rook) into the UCI king move.
///
/// Every other move is returned unchanged.
///
/// ```ignore
/// let board: Board = "4k3/8/8/8/8/8/8/4K2R w K - 0 1".parse().unwrap();
/// let castle = conventional_move(&board, "e1h1".parse().unwrap());
/// assert_eq!(castle.to_string(), "e1g1");
/// ```
pub(crate) fn conventional_move(board: &Board, chess_move: Move) -> Move {
    let color = board.side_to_move();

    let is_castle = board.piece_on(chess_move.from) == Some(Piece::King)
        && board.color_on(chess_move.to) == Some(color)
        && board.piece_on(chess_move.to) == Some(Piece::Rook);

    if !is_castle {
        return chess_move;
    }

    let destination_file = if chess_move.to.file() > chess_move.from.file() {
        File::G
    } else {
        File::C
    };

    Move {
        from: chess_move.from,
        to: Square::new(destination_file, Rank::First.relative_to(color)),
        promotion: None,
    }
}

/// Turn a UCI castling move into cozy-chess form (king takes own rook).
///
/// Only a king move along its back rank to the g or c file, with the right to
/// castle on that side, is changed. Every other move is returned unchanged.
///
/// ```ignore
/// let board: Board = "4k3/8/8/8/8/8/8/4K2R w K - 0 1".parse().unwrap();
/// let castle = cozy_move(&board, "e1g1".parse().unwrap());
/// assert_eq!(castle.to_string(), "e1h1");
/// ```
pub(crate) fn cozy_move(board: &Board, chess_move: Move) -> Move {
    if board.piece_on(chess_move.from) != Some(Piece::King) {
        return chess_move;
    }

    let color = board.side_to_move();
    let back_rank = Rank::First.relative_to(color);

    if chess_move.from.rank() != back_rank || chess_move.to.rank() != back_rank {
        return chess_move;
    }

    let rook_file = match chess_move.to.file() {
        File::G => board.castle_rights(color).short,
        File::C => board.castle_rights(color).long,
        _ => None,
    };

    rook_file.map_or(chess_move, |rook_file| Move {
        from: chess_move.from,
        to: Square::new(rook_file, back_rank),
        promotion: None,
    })
}

/// Return the action number of a move by the side to move on `board`.
///
/// Accepts both UCI and cozy-chess castling. Squares are counted from the mover's
/// side, so mirrored moves by white and black share a number:
///
/// Return `None` if no piece could move that way, such as `a1b4`. Whether the move
/// is legal is not checked. `action_to_move` is the inverse.
///
/// ```ignore
/// let white = Board::default();
/// let mut black = white.clone();
/// black.play("e2e4".parse().unwrap());
///
/// assert_eq!(move_to_action(&white, "e2e4".parse().unwrap()), Some(877));
/// assert_eq!(move_to_action(&black, "e7e5".parse().unwrap()), Some(877));
/// assert_eq!(move_to_action(&white, "a1b4".parse().unwrap()), None);
/// ```
pub(crate) fn move_to_action(board: &Board, chess_move: Move) -> Option<usize> {
    let color = board.side_to_move();
    let chess_move = conventional_move(board, chess_move);
    let from = chess_move.from.relative_to(color);
    let to = chess_move.to.relative_to(color);
    let file_delta = to.file() as i8 - from.file() as i8;
    let rank_delta = to.rank() as i8 - from.rank() as i8;

    let plane = match chess_move.promotion {
        Some(promotion @ (Piece::Knight | Piece::Bishop | Piece::Rook)) => {
            let direction = usize::try_from(file_delta + 1).ok()?;

            let promotion = UNDERPROMOTIONS
                .iter()
                .position(|candidate| *candidate == promotion)?;

            if rank_delta != 1 || direction >= 3 {
                return None;
            }

            UNDERPROMOTION_PLANE_START + direction * UNDERPROMOTIONS.len() + promotion
        }
        Some(Piece::Queen) | None => {
            if let Some(knight) = KNIGHT_OFFSETS
                .iter()
                .position(|offset| *offset == (file_delta, rank_delta))
            {
                QUEEN_MOVE_PLANES + knight
            } else {
                let distance = file_delta.abs().max(rank_delta.abs());

                if distance == 0
                    || file_delta.abs() != 0
                        && rank_delta.abs() != 0
                        && file_delta.abs() != rank_delta.abs()
                {
                    return None;
                }

                let direction = (file_delta.signum(), rank_delta.signum());

                let direction = QUEEN_DIRECTIONS
                    .iter()
                    .position(|candidate| *candidate == direction)?;

                direction * 7 + usize::try_from(distance - 1).ok()?
            }
        }
        Some(Piece::King | Piece::Pawn) => return None,
    };

    Some(from as usize * PLANES_PER_SQUARE + plane)
}

/// Return the move for an action number, for the side to move on `board`.
///
/// A pawn that reaches the last rank becomes a queen unless the action names
/// another piece. Castling uses the cozy-chess form.
///
/// Raise `ValueError` if the number is out of range or the move would leave the
/// board. Whether the move is legal is not checked.
///
/// ```ignore
/// let white = Board::default();
/// let mut black = white.clone();
/// black.play("e2e4".parse().unwrap());
///
/// assert_eq!(action_to_move(&white, 877).unwrap().to_string(), "e2e4");
/// assert_eq!(action_to_move(&black, 877).unwrap().to_string(), "e7e5");
/// assert!(action_to_move(&white, CHESS_ACTION_COUNT).is_err());
/// ```
pub(crate) fn action_to_move(board: &Board, action: usize) -> PyResult<Move> {
    if action >= CHESS_ACTION_COUNT {
        return Err(PyValueError::new_err(format!(
            "chess action {action} is outside {CHESS_ACTION_COUNT} actions"
        )));
    }

    let color = board.side_to_move();
    let from = Square::ALL[action / PLANES_PER_SQUARE];
    let plane = action % PLANES_PER_SQUARE;

    let (file_delta, rank_delta, promotion) = if plane < QUEEN_MOVE_PLANES {
        let (file_delta, rank_delta) = QUEEN_DIRECTIONS[plane / 7];
        let distance = i8::try_from(plane % 7 + 1).expect("queen move distance always fits in i8");
        (file_delta * distance, rank_delta * distance, None)
    } else if plane < UNDERPROMOTION_PLANE_START {
        let (file_delta, rank_delta) = KNIGHT_OFFSETS[plane - QUEEN_MOVE_PLANES];

        (file_delta, rank_delta, None)
    } else {
        let promotion_plane = plane - UNDERPROMOTION_PLANE_START;

        let file_delta = i8::try_from(promotion_plane / UNDERPROMOTIONS.len())
            .expect("underpromotion direction always fits in i8")
            - 1;

        let promotion = UNDERPROMOTIONS[promotion_plane % UNDERPROMOTIONS.len()];

        (file_delta, 1, Some(promotion))
    };

    let to = from
        .try_offset(file_delta, rank_delta)
        .ok_or_else(|| PyValueError::new_err(format!("chess action {action} leaves board")))?;

    let from = from.relative_to(color);
    let to = to.relative_to(color);

    let promotion = promotion.or_else(|| {
        (board.piece_on(from) == Some(Piece::Pawn) && to.rank() == Rank::Eighth.relative_to(color))
            .then_some(Piece::Queen)
    });

    Ok(cozy_move(
        board,
        Move {
            from,
            to,
            promotion,
        },
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    fn assert_legal_move_roundtrip(fen: &str) {
        let board = fen.parse::<Board>().expect("test FEN must parse");
        let mut moves = Vec::new();

        board.generate_moves(|piece_moves| {
            moves.extend(piece_moves);

            false
        });

        let actions = moves
            .iter()
            .map(|chess_move| move_to_action(&board, *chess_move).expect("legal move must encode"))
            .collect::<Vec<_>>();

        assert_eq!(
            actions.iter().copied().collect::<BTreeSet<_>>().len(),
            actions.len(),
            "legal moves must have distinct actions for {fen}",
        );

        moves
            .into_iter()
            .zip(actions)
            .for_each(|(expected, action)| {
                assert_eq!(
                    action_to_move(&board, action).expect("legal action must decode"),
                    expected,
                    "legal move must round-trip for {fen}",
                );
            });
    }

    #[test]
    fn action_encoding_round_trips_special_moves() {
        assert_legal_move_roundtrip("r3k2r/8/8/8/8/8/8/R3K2R w KQkq - 0 1");
        assert_legal_move_roundtrip("r3k2r/8/8/8/8/8/8/R3K2R b KQkq - 0 1");
        assert_legal_move_roundtrip("7k/P7/8/8/8/8/7p/7K w - - 0 1");
        assert_legal_move_roundtrip("7k/P7/8/8/8/8/7p/7K b - - 0 1");
        assert_legal_move_roundtrip("4k3/8/8/3pP3/8/8/8/4K3 w - d6 0 1");
    }

    #[test]
    fn example_conventional_move() {
        let board: Board = "4k3/8/8/8/8/8/8/4K2R w K - 0 1".parse().unwrap();
        let castle = conventional_move(&board, "e1h1".parse().unwrap());
        assert_eq!(castle.to_string(), "e1g1");
    }

    #[test]
    fn example_cozy_move() {
        let board: Board = "4k3/8/8/8/8/8/8/4K2R w K - 0 1".parse().unwrap();
        let castle = cozy_move(&board, "e1g1".parse().unwrap());
        assert_eq!(castle.to_string(), "e1h1");
    }

    #[test]
    fn example_move_to_action() {
        let white = Board::default();
        let mut black = white.clone();
        black.play("e2e4".parse().unwrap());

        assert_eq!(move_to_action(&white, "e2e4".parse().unwrap()), Some(877));
        assert_eq!(move_to_action(&black, "e7e5".parse().unwrap()), Some(877));
        assert_eq!(move_to_action(&white, "a1b4".parse().unwrap()), None);
    }

    #[test]
    fn example_action_to_move() {
        let white = Board::default();
        let mut black = white.clone();
        black.play("e2e4".parse().unwrap());

        assert_eq!(action_to_move(&white, 877).unwrap().to_string(), "e2e4");
        assert_eq!(action_to_move(&black, 877).unwrap().to_string(), "e7e5");
        assert!(action_to_move(&white, CHESS_ACTION_COUNT).is_err());
    }
}
