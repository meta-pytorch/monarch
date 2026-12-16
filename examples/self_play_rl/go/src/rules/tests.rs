/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

use std::sync::Arc;

use mcts_py::GameState;

use super::EMPTY;
use super::GoHistory;
use super::GoState;
use super::board_fingerprint;

fn assert_states_equivalent<
    const BOARD_SIZE: usize,
    const BOARD_CELLS: usize,
    const ACTIONS: usize,
>(
    actual: &GoState<BOARD_SIZE, BOARD_CELLS, ACTIONS>,
    expected: &GoState<BOARD_SIZE, BOARD_CELLS, ACTIONS>,
    context: &str,
) {
    assert_eq!(actual.board, expected.board, "board differs for {context}");

    assert_eq!(
        actual.to_play, expected.to_play,
        "player differs for {context}",
    );

    assert_eq!(
        actual.consecutive_passes, expected.consecutive_passes,
        "pass count differs for {context}",
    );

    assert_eq!(actual.komi, expected.komi, "komi differs for {context}");

    assert_eq!(
        actual.board_fingerprint, expected.board_fingerprint,
        "board fingerprint differs for {context}",
    );

    assert_eq!(
        actual.history.positions().copied().collect::<Vec<_>>(),
        expected.history.positions().copied().collect::<Vec<_>>(),
        "position history differs for {context}",
    );

    assert_eq!(
        actual.legal_actions(),
        expected.legal_actions(),
        "legal actions differ for {context}",
    );

    assert_eq!(
        actual.is_terminal(),
        expected.is_terminal(),
        "terminal status differs for {context}",
    );

    if actual.is_terminal() {
        assert_eq!(
            actual.terminal_value(),
            expected.terminal_value(),
            "terminal value differs for {context}",
        );
    }
}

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

        assert_states_equivalent(&trusted, &validated, &format!("ply {ply}"));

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

    assert_states_equivalent(&mixed, &committed, "canonicalized trusted prefix");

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
