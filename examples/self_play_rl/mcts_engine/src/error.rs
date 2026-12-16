/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Errors of a self-play engine: starting it.

/// Failure that keeps a self-play engine from starting. It returns before any thread starts.
#[derive(Debug, thiserror::Error)]
pub enum StartError {
    /// The engine settings are invalid.
    #[error("{0}")]
    InvalidSettings(String),
}
