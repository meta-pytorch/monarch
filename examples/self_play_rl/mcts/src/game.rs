/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Game and predictor interfaces that search consumes.

/// A search setting that search cannot use, such as a non-finite exploration constant or Dirichlet alpha.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct SearchSettingsError(pub String);

/// A game position and the rules search needs from it: legal actions, transitions, and outcomes.
pub trait GameState: Clone {
    /// Error returned by game transitions and predictor callbacks.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Construct an error for an invalid search input.
    fn invalid_input(message: impl Into<String>) -> Self::Error;

    /// Return whether the game has a final outcome and no further moves.
    fn is_terminal(&self) -> bool;

    /// Return all legal action indices for this position.
    fn legal_actions(&self) -> Vec<usize>;

    /// Return the final value from the side-to-move perspective; call only on a terminal state.
    fn terminal_value(&self) -> f32;

    /// Return the next position after a legal action, or a transition error.
    fn step(&self, action: usize) -> Result<Self, Self::Error>;

    /// Apply an action in place. The default implementation replaces this state with step's result.
    fn step_in_place(&mut self, action: usize) -> Result<(), Self::Error> {
        *self = self.step(action)?;

        Ok(())
    }

    /// Apply an action already known to be legal. Implementations may skip repeated legality checks.
    fn step_known_legal_in_place(&mut self, action: usize) -> Result<(), Self::Error> {
        self.step_in_place(action)
    }

    /// Return the size of the full action space, including currently illegal actions.
    fn action_count(&self) -> usize;
}

/// Policy prior and value returned by a predictor for one game state.
pub trait ModelPrediction {
    /// Return the model prior for the supplied action index.
    fn prior(&self, action: usize) -> f32;

    /// Return the model value from the side-to-move perspective.
    fn value(&self) -> f32;
}

/// Dense action priors and the value from the side-to-move perspective.
pub struct PolicyValuePrediction<const ACTIONS: usize> {
    /// Model priors over the full action space.
    pub policy: [f32; ACTIONS],
    /// Predicted result from the side-to-move perspective.
    pub value: f32,
}

impl<const ACTIONS: usize> ModelPrediction for PolicyValuePrediction<ACTIONS> {
    fn prior(&self, action: usize) -> f32 {
        self.policy[action]
    }

    fn value(&self) -> f32 {
        self.value
    }
}
