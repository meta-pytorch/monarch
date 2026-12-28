/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! From a searched root's visit counts to a training policy and the move to play,
//! and `PolicyTarget`, the compact form a policy is stored in until training.

use rand::Rng;
use rand::rngs::StdRng;
use serde::Deserialize;
use serde::Serialize;

fn best_action_by_visit(visit_counts: &[u32], legal_actions: &[usize]) -> usize {
    let mut best_action = legal_actions[0];
    let mut best_visits = visit_counts[best_action];

    for &action in &legal_actions[1..] {
        let visits = visit_counts[action];

        if visits > best_visits {
            best_action = action;
            best_visits = visits;
        }
    }

    best_action
}

fn visit_policy(visit_counts: &[u32], temperature: f32, legal_actions: &[usize]) -> Vec<f32> {
    let mut policy = vec![0.0; visit_counts.len()];

    if legal_actions.is_empty() {
        return policy;
    }

    if temperature <= 0.0 {
        policy[best_action_by_visit(visit_counts, legal_actions)] = 1.0;

        return policy;
    }

    let mut total = 0.0;

    for &action in legal_actions {
        let adjusted = (visit_counts[action] as f32).powf(1.0 / temperature);
        policy[action] = adjusted;
        total += adjusted;
    }

    if total <= 0.0 {
        let uniform = 1.0 / legal_actions.len() as f32;

        legal_actions.iter().for_each(|&action| {
            policy[action] = uniform;
        });

        return policy;
    }

    legal_actions.iter().for_each(|&action| {
        policy[action] /= total;
    });

    policy
}

fn sample_action(policy: &[f32], legal_actions: &[usize], rng: &mut StdRng) -> usize {
    let threshold = rng.next_u32() as f32 / (u32::MAX as f32 + 1.0);
    let mut cumulative = 0.0;

    for &action in legal_actions {
        cumulative += policy[action];

        if threshold <= cumulative {
            return action;
        }
    }

    legal_actions[legal_actions.len() - 1]
}

/// Selected action, policy target, visit counts, and side-to-move value of one searched root.
pub struct RootSummary {
    /// Action chosen at the requested temperature.
    pub action: usize,
    /// Visit distribution over the full action space.
    pub policy_target: Vec<f32>,
    /// Root child visit counts over the full action space.
    pub visit_counts: Vec<u32>,
    /// Mean backed-up root value from the side-to-move perspective.
    pub root_value: f32,
}

/// Choose an action from a searched root's `visit_counts` over its `legal_actions`.
///
/// The policy target is `visit_policy` at `action_temperature`. A positive
/// temperature samples the action from that policy; zero or less takes the most
/// visited action, and the first legal action wins ties. `root_value` is copied
/// into the summary.
pub(crate) fn summarize(
    visit_counts: Vec<u32>,
    root_value: f32,
    legal_actions: &[usize],
    action_temperature: f32,
    rng: &mut StdRng,
) -> RootSummary {
    let policy_target = visit_policy(&visit_counts, action_temperature, legal_actions);

    let action = if action_temperature <= 0.0 {
        best_action_by_visit(&visit_counts, legal_actions)
    } else {
        sample_action(&policy_target, legal_actions, rng)
    };

    RootSummary {
        action,
        policy_target,
        visit_counts,
        root_value,
    }
}

/// A stored policy target that cannot be rebuilt or expanded.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PolicyTargetError {
    /// The target lists `action` more than once.
    #[error("policy target repeats action {action}")]
    RepeatedAction { action: usize },
    /// The target has no visited action.
    #[error("policy target must contain at least one visit")]
    Empty,
    /// The target names an action outside the action space.
    #[error("policy target action {action} is outside {action_count} actions")]
    ActionOutOfRange { action: usize, action_count: usize },
}

/// Visited root actions and their visit counts, the training target for one position.
///
/// Only actions with at least one visit are stored, in root-legal order, so the
/// target stays small for any action space and keeps exact counts. `into_policy`
/// normalizes the counts into probabilities.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Vec<(usize, u32)>", into = "Vec<(usize, u32)>")]
pub struct PolicyTarget {
    visits: Vec<(usize, u32)>,
}

impl TryFrom<Vec<(usize, u32)>> for PolicyTarget {
    type Error = PolicyTargetError;

    /// Rebuild a stored target; see `PolicyTarget::try_from_visits`.
    fn try_from(visits: Vec<(usize, u32)>) -> Result<Self, Self::Error> {
        Self::try_from_visits(visits)
    }
}

impl From<PolicyTarget> for Vec<(usize, u32)> {
    fn from(target: PolicyTarget) -> Self {
        target.visits
    }
}

impl PolicyTarget {
    /// Keep the visited entries of `visit_counts` among `legal_actions`, in that order.
    pub fn new(visit_counts: &[u32], legal_actions: &[usize]) -> Self {
        let visits = legal_actions
            .iter()
            .map(|&action| (action, visit_counts[action]))
            .filter(|&(_, visits)| visits > 0)
            .collect();

        Self { visits }
    }

    /// Rebuild a stored target. Reject repeated actions.
    pub fn try_from_visits(visits: Vec<(usize, u32)>) -> Result<Self, PolicyTargetError> {
        let mut actions: Vec<usize> = visits.iter().map(|&(action, _)| action).collect();
        actions.sort_unstable();

        if let Some(pair) = actions.windows(2).find(|pair| pair[0] == pair[1]) {
            return Err(PolicyTargetError::RepeatedAction { action: pair[0] });
        }

        Ok(Self { visits })
    }

    /// Return the visited actions and their visit counts, in root-legal order.
    pub fn visits(&self) -> &[(usize, u32)] {
        &self.visits
    }

    /// Reject an empty target or an action outside `action_count` actions.
    pub fn validate(&self, action_count: usize) -> Result<(), PolicyTargetError> {
        if self.visits.is_empty() {
            return Err(PolicyTargetError::Empty);
        }

        match self
            .visits
            .iter()
            .find(|&&(action, _)| action >= action_count)
        {
            Some(&(action, _)) => Err(PolicyTargetError::ActionOutOfRange {
                action,
                action_count,
            }),
            None => Ok(()),
        }
    }

    /// Expand to probabilities over `action_count` actions. Reject a target that `validate` rejects.
    pub fn into_policy(self, action_count: usize) -> Result<Vec<f32>, PolicyTargetError> {
        self.validate(action_count)?;
        let mut visit_counts = vec![0; action_count];

        for &(action, visits) in &self.visits {
            visit_counts[action] = visits;
        }

        let legal_actions: Vec<usize> = self.visits.iter().map(|&(action, _)| action).collect();

        Ok(visit_policy(&visit_counts, 1.0, &legal_actions))
    }
}

#[cfg(test)]
mod tests {
    use super::PolicyTarget;
    use super::PolicyTargetError;
    use super::visit_policy;

    fn bits(policy: &[f32]) -> Vec<u32> {
        policy.iter().map(|value| value.to_bits()).collect()
    }

    #[test]
    fn stored_target_reproduces_the_visit_distribution_exactly() {
        let visit_counts = vec![0, 1, 7, 13, 70_000, 0];
        let legal_actions = vec![4, 0, 1, 2, 3];
        let expected = visit_policy(&visit_counts, 1.0, &legal_actions);
        let target = PolicyTarget::new(&visit_counts, &legal_actions);

        assert_eq!(
            target.visits(),
            &[(4, 70_000), (1, 1), (2, 7), (3, 13)],
            "only visited legal actions are kept, in legal order, with counts above u16"
        );

        let restored = target
            .into_policy(visit_counts.len())
            .expect("a visited target should expand");

        assert_eq!(
            bits(&restored),
            bits(&expected),
            "the target must reproduce each visit-proportional float exactly",
        );

        assert!(
            restored[2] > 0.0 && restored[3] > restored[2],
            "lower-visit moves keep proportional mass instead of collapsing to the top move"
        );
    }

    #[test]
    fn invalid_targets_are_rejected() {
        assert_eq!(
            PolicyTarget::try_from_visits(vec![(1, 2), (1, 3)]),
            Err(PolicyTargetError::RepeatedAction { action: 1 })
        );

        assert_eq!(
            PolicyTarget::try_from_visits(vec![(9, 2)])
                .expect("a well-formed target should build")
                .into_policy(5),
            Err(PolicyTargetError::ActionOutOfRange {
                action: 9,
                action_count: 5
            }),
            "an action outside the action space should not expand"
        );

        assert_eq!(
            PolicyTarget::new(&[0, 0], &[0, 1]).into_policy(2),
            Err(PolicyTargetError::Empty),
            "a target without visits should not expand"
        );
    }
}
