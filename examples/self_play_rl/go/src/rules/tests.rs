/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::sync::Arc;

use mcts::GameState;

use super::BLACK;
use super::EMPTY;
use super::GoHistory;
use super::GoState;
use super::NO_GROUP;
use super::PointMoveError;
use super::WHITE;
use super::board_fingerprint;
use super::go_max_turns;

fn assert_legal_point_actions_match_reference<
    const BOARD_SIZE: usize,
    const BOARD_CELLS: usize,
    const ACTIONS: usize,
>(
    state: &GoState<BOARD_SIZE, BOARD_CELLS, ACTIONS>,
    context: &str,
) -> Vec<usize> {
    let reference: Vec<_> = (0..BOARD_CELLS)
        .filter(|&action| state.is_legal_point_move_reference(action))
        .collect();

    let optimized = state.legal_point_actions();

    assert_eq!(
        optimized, reference,
        "legal point actions differ for {context}; board={:?}",
        state.board,
    );

    optimized
}

fn exercise_reachable_positions<
    const BOARD_SIZE: usize,
    const BOARD_CELLS: usize,
    const ACTIONS: usize,
>(
    game_count: usize,
    max_plies: usize,
) {
    for game_index in 0..game_count {
        let mut state = GoState::<BOARD_SIZE, BOARD_CELLS, ACTIONS>::initial(0.0);

        for ply in 0..max_plies {
            let context = format!("game {game_index}, ply {ply}");
            let legal_actions = assert_legal_point_actions_match_reference(&state, &context);

            if legal_actions.is_empty() {
                break;
            }

            let action_index = game_index
                .wrapping_mul(97)
                .wrapping_add(ply.wrapping_mul(53))
                .wrapping_add(game_index.wrapping_mul(ply).wrapping_mul(11))
                % legal_actions.len();

            state
                .step_in_place(legal_actions[action_index])
                .expect("reference-legal point action should apply");
        }
    }
}

#[test]
fn legal_point_group_analysis_matches_reference_on_reachable_positions() {
    exercise_reachable_positions::<5, 25, 26>(64, 80);
    exercise_reachable_positions::<9, 81, 82>(32, 180);
}

#[test]
fn trusted_steps_match_validated_steps_and_share_committed_history() {
    let root = GoState::<5, 25, 26>::initial(0.0);
    let mut validated = root.clone();
    let mut trusted = root.clone();

    assert!(Arc::ptr_eq(
        &root.history.committed_positions,
        &trusted.history.committed_positions,
    ));

    for (ply, action) in [1, 0, 5, 24, 25, 25].into_iter().enumerate() {
        validated
            .step_in_place(action)
            .expect("validated action should apply");

        trusted
            .step_known_legal_in_place(action)
            .expect("trusted action should apply");

        assert_eq!(trusted, validated, "states differ at ply {ply}");

        // Superko checks search speculative and committed history separately.
        assert_eq!(
            trusted.legal_actions(),
            validated.legal_actions(),
            "legal actions differ at ply {ply}",
        );

        assert_eq!(
            trusted.board_fingerprint,
            board_fingerprint(&trusted.board),
            "trusted board fingerprint should match at ply {ply}",
        );

        assert!(Arc::ptr_eq(
            &root.history.committed_positions,
            &trusted.history.committed_positions,
        ));
    }

    assert_eq!(trusted.board[0], EMPTY, "white stone should be captured");
    assert!(trusted.is_terminal(), "two passes should end the game");

    assert_eq!(
        root.history.positions().copied().collect::<Vec<_>>(),
        vec![[EMPTY; 25]],
        "trusted stepping should not mutate root positions",
    );

    assert_eq!(
        trusted.history.speculative.len(),
        6,
        "trusted moves should remain in the speculative suffix",
    );

    let mut mixed = root.clone();
    let mut committed = root.clone();

    for action in [1, 0] {
        mixed
            .step_known_legal_in_place(action)
            .expect("trusted prefix action should apply");

        committed
            .step_in_place(action)
            .expect("committed prefix action should apply");
    }

    mixed
        .step_in_place(5)
        .expect("validated capture after trusted prefix should apply");

    committed
        .step_in_place(5)
        .expect("committed capture should apply");

    assert_eq!(
        mixed, committed,
        "a validated step should fold the trusted prefix into the same state",
    );

    assert!(
        mixed.history.speculative.is_empty(),
        "validated stepping should fold the speculative suffix",
    );
}

#[test]
fn legal_point_group_analysis_preserves_capture_suicide_and_ko() {
    let mut previous_board = [EMPTY; 25];

    for action in [7, 11, 13, 17] {
        previous_board[action] = -1;
    }

    for action in [8, 14, 18] {
        previous_board[action] = 1;
    }

    let mut before_capture = GoState::<5, 25, 26>::new(previous_board, 1, 0, 0.0, Vec::new());

    let capture_actions =
        assert_legal_point_actions_match_reference(&before_capture, "before ko capture");

    assert!(capture_actions.contains(&12), "ko capture should be legal");

    before_capture
        .step_in_place(12)
        .expect("ko capture should apply");

    assert_eq!(before_capture.board[12], 1, "capturing stone should remain");

    assert_eq!(
        before_capture.board[13], EMPTY,
        "captured stone should be removed"
    );

    let mut without_ko_history = before_capture.clone();
    without_ko_history.history = GoHistory::new(vec![without_ko_history.board]);

    let recapture_actions = assert_legal_point_actions_match_reference(
        &without_ko_history,
        "recapture without positional history",
    );

    assert!(
        recapture_actions.contains(&13),
        "recapture should otherwise be legal",
    );

    let ko_actions = assert_legal_point_actions_match_reference(&before_capture, "positional ko");

    assert!(
        !ko_actions.contains(&13),
        "positional superko should reject recapture",
    );

    let mut suffix_ko = GoState::<5, 25, 26>::new(previous_board, 1, 0, 0.0, Vec::new());
    suffix_ko.history = GoHistory::new(Vec::new());

    suffix_ko
        .step_known_legal_in_place(12)
        .expect("initial ko capture should apply");

    assert!(
        suffix_ko.legal_point_actions().contains(&13),
        "recapture should be legal without the starting position in history",
    );

    suffix_ko
        .step_known_legal_in_place(13)
        .expect("ko recapture should apply");

    assert!(
        !suffix_ko.legal_point_actions().contains(&12),
        "superko should reject a capture repeated only in the speculative suffix",
    );

    let mut suicide_board = [EMPTY; 25];

    for action in [7, 11, 13, 17] {
        suicide_board[action] = -1;
    }

    let suicide_state = GoState::<5, 25, 26>::new(suicide_board, 1, 0, 0.0, Vec::new());
    let suicide_actions = assert_legal_point_actions_match_reference(&suicide_state, "suicide");

    assert!(
        !suicide_actions.contains(&12),
        "non-capturing suicide should remain illegal",
    );
}

#[test]
fn position_fingerprint_collisions_fall_back_to_exact_comparison() {
    let mut state = GoState::<5, 25, 26>::initial(0.0);
    let mut unrelated = [EMPTY; 25];
    unrelated[1] = -1;

    let repeated = {
        let mut board = state.board;
        board[0] = state.to_play;

        board
    };

    state.history = GoHistory::new(vec![unrelated]);
    state.history.committed_fingerprints = Arc::new(vec![board_fingerprint(&repeated)]);

    assert!(
        state.legal_point_actions().contains(&0),
        "a fingerprint collision must not create a false superko match",
    );
}

#[test]
fn example_go_max_turns() {
    assert_eq!(go_max_turns(19 * 19), 722);
}

#[test]
fn example_board_fingerprint() {
    let empty = [EMPTY; 25];
    let mut stone = empty;
    stone[12] = BLACK;
    assert_ne!(board_fingerprint(&stone), board_fingerprint(&empty));

    stone[12] = EMPTY;
    assert_eq!(board_fingerprint(&stone), board_fingerprint(&empty));
}

#[test]
fn example_positions() {
    let mut game = GoState::<5, 25, 26>::initial(0.5);
    game.step_in_place(12).unwrap();
    game.step_in_place(25).unwrap(); // the pass adds the same board again
    let boards: Vec<_> = game.history.positions().collect();
    assert_eq!(boards, [&[EMPTY; 25], &game.board, &game.board]);
}

#[test]
fn example_go_state() {
    let mut game = GoState::<5, 25, 26>::initial(0.5);
    game.step_in_place(12).unwrap(); // black plays the centre
    game.step_in_place(25).unwrap(); // white passes
    game.step_in_place(25).unwrap(); // black passes, which ends the game
    assert!(game.is_terminal());
    assert_eq!(game.black_score_margin(), 24.5);
    assert_eq!((game.to_play, game.terminal_value()), (WHITE, -1.0)); // white lost
}

#[test]
fn example_initial() {
    let game = GoState::<5, 25, 26>::initial(0.5);
    assert_eq!((game.board, game.to_play), ([EMPTY; 25], BLACK));
}

#[test]
fn example_checked_point_move() {
    let mut game = GoState::<5, 25, 26>::initial(0.5);
    for action in [1, 24, 5] {
        game.step_in_place(action).unwrap(); // black takes both points next to corner 0
    }
    assert_eq!(game.checked_point_move(1), Err(PointMoveError::Occupied));
    assert_eq!(game.checked_point_move(0), Err(PointMoveError::Suicide));
    assert!(game.checked_point_move(12).is_ok());
}

#[test]
fn example_place_stone_and_capture() {
    let mut game = GoState::<5, 25, 26>::initial(0.5);
    game.step_in_place(1).unwrap(); // black
    game.step_in_place(0).unwrap(); // white, in the corner
    let board = game.place_stone_and_capture(5); // black takes its last liberty
    assert_eq!((board[0], board[5]), (EMPTY, BLACK));
}

#[test]
fn example_group_stones_and_liberty_count() {
    let mut game = GoState::<5, 25, 26>::initial(0.5);
    game.step_in_place(12).unwrap();
    let mut group = [0; 25];
    let found = game.group_stones_and_liberty_count(&game.board, 12, &mut group);
    assert_eq!(found, (1, 4)); // one stone with four liberties
    assert_eq!(group[0], 12);
}

#[test]
fn example_group_has_liberty() {
    let game = GoState::<5, 25, 26>::initial(0.5);
    let mut board = [EMPTY; 25];
    board[0] = WHITE;
    assert!(game.group_has_liberty(&board, 0));

    board[1] = BLACK;
    board[5] = BLACK;
    assert!(!game.group_has_liberty(&board, 0));
}

#[test]
fn example_neighbors() {
    let game = GoState::<5, 25, 26>::initial(0.5);
    let (corner, count) = game.neighbors(0);
    assert_eq!(corner[..count], [5, 1]);
    let (centre, count) = game.neighbors(12);
    assert_eq!(centre[..count], [7, 17, 11, 13]);
}

#[test]
fn example_position_history_contains() {
    let mut game = GoState::<5, 25, 26>::initial(0.5);
    game.step_in_place(12).unwrap();
    assert!(game.position_history_contains(&[EMPTY; 25])); // the start of the game
    assert!(!game.position_history_contains(&[BLACK; 25]));
}

#[test]
fn example_analyze_groups() {
    let mut game = GoState::<5, 25, 26>::initial(0.5);
    for action in [11, 0, 12] {
        game.step_in_place(action).unwrap(); // black: 11 and 12, white: 0
    }
    let groups = game.analyze_groups();
    assert_eq!((groups.group_ids[12], groups.liberty_counts[11]), (11, 6));
    assert_eq!((groups.group_ids[0], groups.liberty_counts[0]), (0, 2));
    assert_eq!(groups.group_ids[24], NO_GROUP);
}

#[test]
fn example_legal_point_actions() {
    let mut game = GoState::<5, 25, 26>::initial(0.5);
    assert_eq!(game.legal_point_actions(), (0..25).collect::<Vec<_>>());

    game.step_in_place(12).unwrap();
    assert!(!game.legal_point_actions().contains(&12));
}

#[test]
fn example_black_score_margin() {
    let mut game = GoState::<5, 25, 26>::initial(0.5);
    assert_eq!(game.black_score_margin(), -0.5); // nobody owns the empty board

    game.step_in_place(12).unwrap();
    assert_eq!(game.black_score_margin(), 24.5); // one stone owns all 25 points
}

#[test]
fn example_score_board() {
    let mut game = GoState::<5, 25, 26>::initial(0.5);
    game.step_in_place(12).unwrap();
    assert_eq!(game.score_board(), 25);

    game.step_in_place(0).unwrap(); // the empty points now touch both colours
    assert_eq!(game.score_board(), 0); // one stone each
}

#[test]
fn example_is_terminal() {
    let mut game = GoState::<5, 25, 26>::initial(0.5);
    game.step_in_place(25).unwrap();
    assert!(!game.is_terminal());

    game.step_in_place(25).unwrap();
    assert!(game.is_terminal());
}

#[test]
fn example_legal_actions() {
    let mut game = GoState::<5, 25, 26>::initial(0.5);
    assert_eq!(game.legal_actions(), (0..=25).collect::<Vec<_>>()); // 25 is the pass

    game.step_in_place(25).unwrap();
    game.step_in_place(25).unwrap();
    assert!(game.legal_actions().is_empty());
}

#[test]
fn example_terminal_value() {
    let mut game = GoState::<5, 25, 26>::initial(0.5);
    game.step_in_place(12).unwrap(); // black now owns the whole board
    assert_eq!((game.to_play, game.terminal_value()), (WHITE, -1.0));

    game.step_in_place(25).unwrap(); // white passes
    assert_eq!((game.to_play, game.terminal_value()), (BLACK, 1.0));
}

#[test]
fn example_step() {
    let start = GoState::<5, 25, 26>::initial(0.5);
    let next = start.step(12).unwrap();
    assert_eq!((start.board[12], next.board[12]), (EMPTY, BLACK));
}

#[test]
fn example_step_in_place() {
    let mut game = GoState::<5, 25, 26>::initial(0.5);
    game.step_in_place(12).unwrap();
    assert_eq!((game.board[12], game.to_play), (BLACK, WHITE));

    let before = game.clone();
    assert!(game.step_in_place(12).is_err()); // occupied
    assert_eq!(game, before);
}

#[test]
fn example_step_known_legal_in_place() {
    let mut tried = GoState::<5, 25, 26>::initial(0.5);
    let mut played = tried.clone();
    tried.step_known_legal_in_place(12).unwrap();
    played.step_in_place(12).unwrap();
    assert_eq!(tried, played);
}
