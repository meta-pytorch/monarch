/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! The Monte Carlo tree search algorithm, for any game and predictor runtime.
//!
//! Implement `GameState` and `ModelPrediction` to search a game. `SearchTree`
//! searches one position, either blocking on a predictor closure or handing
//! leaves to a driver; `mcts_engine` is the self-play driver. This crate has no
//! Python dependency.

mod game;
mod policy;
mod search;
#[cfg(test)]
mod test_support;
mod tree;

pub use game::*;
pub use policy::*;
pub use rand::rngs::StdRng;
pub use search::*;
pub use tree::*;
