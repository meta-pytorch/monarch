/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! A tiny two-move game, a uniform predictor, and a streaming game for tests.

use mcts::GameState;
use mcts::PolicyValuePrediction;

use crate::SelfPlayGame;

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
fn predict_test_states(states: &[TestState]) -> Result<Vec<PolicyValuePrediction<2>>, TestError> {
    Ok(states
        .iter()
        .map(|_| PolicyValuePrediction {
            policy: [0.5, 0.5],
            value: 0.0,
        })
        .collect())
}

/// How `TestGame` answers a prediction batch and builds training examples.
#[derive(Clone, Copy)]
pub(crate) enum TestPredictor {
    /// One uniform prediction per state.
    Uniform,
    /// An error for the whole batch.
    Fail,
    /// Uniform predictions, but building a training example panics in the worker.
    PanicOnExample,
}

/// Streaming game for `TestState`. Its predictor handle is a checkpoint tag, and
/// each example is the recorded position's move count with its outcome.
#[derive(Clone, Copy)]
pub(crate) struct TestGame {
    pub(crate) predictor: TestPredictor,
}

impl SelfPlayGame for TestGame {
    type Predictor = i64;
    type State = TestState;
    type Prediction = PolicyValuePrediction<2>;
    type Example = (usize, f32);

    fn initial_state(&self) -> TestState {
        TestState { moves: 0 }
    }

    fn predict_batch(
        &self,
        _predictor: &i64,
        states: &[TestState],
    ) -> Result<Vec<Self::Prediction>, TestError> {
        match self.predictor {
            TestPredictor::Uniform | TestPredictor::PanicOnExample => predict_test_states(states),
            TestPredictor::Fail => Err(TestError("test predictor failed".to_owned())),
        }
    }

    fn training_example(&self, state: &TestState, _policy: Vec<f32>, outcome: f32) -> (usize, f32) {
        assert!(
            !matches!(self.predictor, TestPredictor::PanicOnExample),
            "test example panicked"
        );

        (state.moves, outcome)
    }

    fn should_adjudicate(&self, _state: &TestState, _move_index: usize) -> bool {
        false
    }
}
