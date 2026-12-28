/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! A tiny game and a uniform predictor for tests.

use crate::game::GameState;
use crate::game::PolicyValuePrediction;

/// A test game's rule or predictor failure.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct TestError(pub(crate) String);

/// A game that ends after four moves, with two legal actions per position.
#[derive(Clone)]
pub(crate) struct TestState {
    pub(crate) moves: usize,
}

impl GameState for TestState {
    type Error = TestError;

    fn invalid_input(message: impl Into<String>) -> Self::Error {
        TestError(message.into())
    }

    fn is_terminal(&self) -> bool {
        self.moves >= 4
    }

    fn legal_actions(&self) -> Vec<usize> {
        if self.is_terminal() {
            Vec::new()
        } else {
            vec![0, 1]
        }
    }

    fn terminal_value(&self) -> f32 {
        1.0
    }

    fn step(&self, action: usize) -> Result<Self, Self::Error> {
        if action >= 2 || self.is_terminal() {
            return Err(Self::invalid_input("invalid test move"));
        }

        Ok(Self {
            moves: self.moves + 1,
        })
    }

    fn action_count(&self) -> usize {
        2
    }
}

/// Return a uniform prior and a zero value for every state.
pub(crate) fn predict_test_states(
    states: &[TestState],
) -> Result<Vec<PolicyValuePrediction<2>>, TestError> {
    Ok(states
        .iter()
        .map(|_| PolicyValuePrediction {
            policy: [0.5, 0.5],
            value: 0.0,
        })
        .collect())
}
