/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Calls into the Python packed-legal-logit predictor.
//!
//! The predictor is called as `predictor(positions, legal_logit_indices,
//! batch_size)`. `positions` is a bytearray of `batch_size *
//! CHESS_ENCODED_LEN` int8 cells. `legal_logit_indices` is a bytearray of
//! native-endian int32 indices `state_index * CHESS_ACTION_COUNT + action`,
//! one per legal action, grouped by state and sorted within each state. It
//! must return `(legal_logits, values)`: float32 buffers with one logit per
//! index and one value per state. The legal logits are softmaxed here.

use mcts_py::GameState;
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyByteArray;

use crate::actions::CHESS_ACTION_COUNT;
use crate::encoding::CHESS_ENCODED_LEN;
use crate::encoding::encode_chess_state;
use crate::state::ChessState;

/// Legal-move priors, sorted by action, and the side-to-move value for one position.
pub(crate) struct ChessPolicyValuePrediction {
    legal_policy: Box<[(usize, f32)]>,
    value: f32,
}

impl mcts_py::ModelPrediction for ChessPolicyValuePrediction {
    fn prior(&self, action: usize) -> f32 {
        let index = self
            .legal_policy
            .binary_search_by_key(&action, |(candidate, _)| *candidate)
            .unwrap_or_else(|_| panic!("chess prediction is missing legal action {action}"));

        self.legal_policy[index].1
    }

    fn value(&self) -> f32 {
        self.value
    }
}

struct ChessModelInputs {
    encoded_positions: Vec<u8>,
    legal_actions: Vec<Vec<usize>>,
    flat_legal_logit_indices: Vec<u8>,
}

/// Encode non-terminal states (the search never predicts terminal ones) and their legal actions.
fn encode_chess_model_inputs(states: &[ChessState]) -> PyResult<ChessModelInputs> {
    let mut encoded_positions = Vec::with_capacity(states.len() * CHESS_ENCODED_LEN);
    let mut legal_actions = Vec::with_capacity(states.len());
    let mut flat_legal_logit_indices = Vec::new();

    for (state_index, state) in states.iter().enumerate() {
        encoded_positions.extend(encode_chess_state(state).map(|value| value as u8));
        let state_legal_actions = state.legal_actions();

        for &action in &state_legal_actions {
            let flat_index = state_index * CHESS_ACTION_COUNT + action;

            let flat_index = i32::try_from(flat_index).map_err(|_| {
                PyValueError::new_err(format!(
                    "chess legal logit index {flat_index} does not fit in int32",
                ))
            })?;

            flat_legal_logit_indices.extend_from_slice(&flat_index.to_ne_bytes());
        }

        legal_actions.push(state_legal_actions);
    }

    Ok(ChessModelInputs {
        encoded_positions,
        legal_actions,
        flat_legal_logit_indices,
    })
}

/// Softmax `logits` over `actions`; use a uniform policy if the softmax mass is not finite.
fn normalize_legal_logits(actions: Vec<usize>, logits: &[f32]) -> Box<[(usize, f32)]> {
    let max_logit = logits.iter().copied().fold(f32::NEG_INFINITY, f32::max);

    let mut policy: Vec<_> = actions
        .into_iter()
        .zip(logits.iter().map(|logit| (*logit - max_logit).exp()))
        .collect();

    let policy_mass: f32 = policy.iter().map(|(_, prior)| prior).sum();

    if policy_mass.is_finite() && policy_mass > 0.0 {
        policy
            .iter_mut()
            .for_each(|(_, prior)| *prior /= policy_mass);
    } else if !policy.is_empty() {
        let uniform_prior = 1.0 / policy.len() as f32;

        policy
            .iter_mut()
            .for_each(|(_, prior)| *prior = uniform_prior);
    }

    policy.into_boxed_slice()
}

/// Predict non-terminal `states`, in input order.
///
/// Input encoding runs with the GIL released. Raise `ValueError` if the
/// predictor returns buffers of the wrong length or layout.
#[tracing::instrument(skip_all, fields(batch_size = states.len()))]
pub(crate) fn call_chess_model_predictor(
    predictor: &Bound<'_, PyAny>,
    states: &[ChessState],
) -> PyResult<Vec<ChessPolicyValuePrediction>> {
    if states.is_empty() {
        return Ok(Vec::new());
    }

    let model_inputs = predictor
        .py()
        .detach(|| encode_chess_model_inputs(states))?;

    let expected_legal_logits = model_inputs
        .legal_actions
        .iter()
        .map(Vec::len)
        .sum::<usize>();

    let result = predictor.call1((
        PyByteArray::new(predictor.py(), &model_inputs.encoded_positions),
        PyByteArray::new(predictor.py(), &model_inputs.flat_legal_logit_indices),
        states.len(),
    ))?;

    let values_buffer: PyBuffer<f32> = result.get_item(1)?.extract()?;
    let legal_logits_buffer: PyBuffer<f32> = result.get_item(0)?.extract()?;

    // SAFETY: the GIL is held and no Python code runs until both slices are
    // dropped at the end of this function, so the predictor cannot change the
    // buffers while they are borrowed.
    let (values, legal_logits) = unsafe {
        (
            mcts_py::buffer_as_slice(&values_buffer, states.len(), "value")?,
            mcts_py::buffer_as_slice(
                &legal_logits_buffer,
                expected_legal_logits,
                "legal policy logits",
            )?,
        )
    };

    let mut logit_offset = 0;

    Ok(model_inputs
        .legal_actions
        .into_iter()
        .zip(values)
        .map(|(actions, &value)| {
            let logit_end = logit_offset + actions.len();

            let legal_policy =
                normalize_legal_logits(actions, &legal_logits[logit_offset..logit_end]);

            logit_offset = logit_end;

            ChessPolicyValuePrediction {
                legal_policy,
                value,
            }
        })
        .collect())
}
