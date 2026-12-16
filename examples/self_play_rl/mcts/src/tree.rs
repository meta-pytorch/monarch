/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! Search tree nodes, PUCT selection, virtual visits, expansion, and backup.

use rand::rngs::StdRng;
use rand_distr::Distribution;
use rand_distr::Gamma;

use crate::game::GameState;
use crate::game::ModelPrediction;
use crate::game::SearchSettingsError;

/// Search subtree with action priors and backed-up visits. Values use the side-to-move perspective.
pub struct Node {
    /// Action prior assigned by the parent, or one for a retained root.
    prior: f32,
    /// Completed real visits; excludes temporary virtual visits.
    pub visit_count: u32,
    /// Sum of backed-up values from this node's side-to-move perspective.
    value_sum: f32,
    /// Legal action indices paired with their child subtrees.
    pub(crate) children: Box<[(usize, Node)]>,
    virtual_visits: u32,
}

impl Node {
    /// Create an unexpanded node with zero visits and the supplied action prior.
    pub(crate) fn new(prior: f32) -> Self {
        Self {
            prior,
            visit_count: 0,
            value_sum: 0.0,
            children: Box::default(),
            virtual_visits: 0,
        }
    }

    /// Return the mean backed-up value, or zero before the first visit.
    pub(crate) fn value(&self) -> f32 {
        if self.visit_count == 0 {
            0.0
        } else {
            self.value_sum / self.visit_count as f32
        }
    }

    /// Consume this tree and retain the chosen child with prior one. Return None if that action was not expanded.
    pub(crate) fn take_child_root(self, action: usize) -> Option<Self> {
        self.children
            .into_vec()
            .into_iter()
            .find_map(|(child_action, mut child)| {
                if child_action != action {
                    return None;
                }

                child.prior = 1.0;

                Some(child)
            })
    }

    /// Restrict a reused root to `legal_actions`, the actions allowed at the root.
    ///
    /// A reused subtree was expanded as an interior node, so it can hold children
    /// that the root forbids (for example Go passes before `min_pass_moves`).
    /// Removed children take their visits and value out of this node, and the
    /// remaining priors are renormalized, or made uniform if they have no mass.
    /// If no child remains, the node becomes unexpanded and needs a root prediction.
    pub(crate) fn retain_root_legal_children(&mut self, legal_actions: &[usize]) {
        let (kept, removed): (Vec<_>, Vec<_>) = std::mem::take(&mut self.children)
            .into_vec()
            .into_iter()
            .partition(|(action, _)| legal_actions.contains(action));

        for (_, child) in &removed {
            self.visit_count -= child.visit_count;
            self.value_sum += child.value_sum;
        }

        let policy_mass: f32 = kept.iter().map(|(_, child)| child.prior).sum();
        let uniform_prior = 1.0 / kept.len().max(1) as f32;

        self.children = kept
            .into_iter()
            .map(|(action, mut child)| {
                child.prior = if policy_mass > 0.0 {
                    child.prior / policy_mass
                } else {
                    uniform_prior
                };

                (action, child)
            })
            .collect();
    }

    /// Return the pending simulations whose path passes through this node.
    pub fn virtual_visits(&self) -> u32 {
        self.virtual_visits
    }

    /// Return each child's visit count, indexed by action; unexpanded actions have zero.
    pub(crate) fn visit_counts(&self, action_count: usize) -> Vec<u32> {
        let mut visit_counts = vec![0; action_count];

        self.children.iter().for_each(|(action, child)| {
            visit_counts[*action] = child.visit_count;
        });

        visit_counts
    }

    /// Expand an unexpanded node from a predictor result using the state's legal actions.
    fn expand_from_prediction<State, Prediction>(&mut self, state: &State, prediction: &Prediction)
    where
        State: GameState,
        Prediction: ModelPrediction,
    {
        self.expand_with_legal_actions(&state.legal_actions(), |action| prediction.prior(action));
    }

    /// Expand with one child per legal action, priors normalized over those actions.
    ///
    /// Priors that sum to zero become uniform. An expanded node or an empty action set
    /// is left unchanged.
    pub(crate) fn expand_with_legal_actions(
        &mut self,
        legal_actions: &[usize],
        prior_for_action: impl FnMut(usize) -> f32,
    ) {
        if !self.children.is_empty() || legal_actions.is_empty() {
            return;
        }

        let priors: Vec<f32> = legal_actions
            .iter()
            .copied()
            .map(prior_for_action)
            .collect();

        let policy_mass: f32 = priors.iter().sum();
        let uniform_prior = 1.0 / legal_actions.len() as f32;

        self.children = legal_actions
            .iter()
            .zip(priors)
            .map(|(&action, prior)| {
                let prior = if policy_mass > 0.0 {
                    prior / policy_mass
                } else {
                    uniform_prior
                };

                (action, Node::new(prior))
            })
            .collect();
    }

    /// Mix normalized Dirichlet noise into every child prior.
    ///
    /// Each prior becomes `(1 - epsilon) * prior + epsilon * noise`, where the noise
    /// is a Dirichlet(`alpha`) sample over the children. Nonpositive `alpha` or
    /// `epsilon`, or an unexpanded node, leaves the priors unchanged. Reject a
    /// non-finite `alpha`.
    pub(crate) fn apply_root_noise(
        &mut self,
        alpha: f64,
        epsilon: f32,
        rng: &mut StdRng,
    ) -> Result<(), SearchSettingsError> {
        if self.children.is_empty() || alpha <= 0.0 || epsilon <= 0.0 {
            return Ok(());
        }

        let gamma = Gamma::new(alpha, 1.0)
            .map_err(|error| SearchSettingsError(format!("invalid dirichlet alpha: {error}")))?;

        let samples: Vec<f32> = self
            .children
            .iter()
            .map(|_| gamma.sample(rng) as f32)
            .collect();

        let sample_total: f32 = samples.iter().sum();

        if sample_total <= 0.0 {
            return Ok(());
        }

        for ((_, child), sample) in self.children.iter_mut().zip(samples) {
            child.prior = (1.0 - epsilon) * child.prior + epsilon * (sample / sample_total);
        }

        Ok(())
    }

    /// Walk the tree to the next leaf with `puct` and add a virtual visit along its path.
    ///
    /// At each expanded node this takes the child with the best PUCT score and
    /// records its child index, so the finish or cancel call updates the same nodes.
    ///
    /// ```text
    /// root
    /// |-- child 0
    /// |   `-- child 0
    /// |       `-- leaf  path=[0, 0]
    /// |-- child 1
    /// `-- child 2
    /// ```
    ///
    /// A terminal leaf carries its exact value and needs no prediction.
    pub(crate) fn begin_simulation<State>(
        &mut self,
        state: State,
        puct: Puct,
    ) -> Result<SimulationLeaf<State>, State::Error>
    where
        State: GameState,
    {
        let mut current_node: &Node = self;
        let mut current_state = state;
        let mut path = Vec::new();

        let terminal_value = loop {
            if current_state.is_terminal() {
                break Some(current_state.terminal_value());
            }

            if current_node.children.is_empty() {
                break None;
            }

            let child_index = puct.select_child(current_node).ok_or_else(|| {
                State::invalid_input(
                    "no child has a finite PUCT score; check the predictor's priors",
                )
            })?;

            let action = current_node.children[child_index].0;
            current_state.step_known_legal_in_place(action)?;
            path.push(child_index);
            current_node = &current_node.children[child_index].1;
        };

        self.add_virtual_visit(&path);

        Ok(SimulationLeaf {
            pending: PendingSimulation { path },
            state: current_state,
            terminal_value,
        })
    }

    /// Expand the simulation's leaf from `prediction` and back its value up the path.
    pub(crate) fn finish_simulation<State, Prediction>(
        &mut self,
        pending: PendingSimulation,
        leaf_state: &State,
        prediction: &Prediction,
    ) where
        State: GameState,
        Prediction: ModelPrediction,
    {
        self.remove_virtual_visit(&pending.path);

        self.back_up(&pending.path, |leaf| {
            leaf.expand_from_prediction(leaf_state, prediction);

            prediction.value()
        });
    }

    /// Back a terminal leaf's exact `value` up the simulation's path.
    pub(crate) fn finish_terminal_simulation(&mut self, pending: PendingSimulation, value: f32) {
        self.remove_virtual_visit(&pending.path);
        self.back_up(&pending.path, |_| value);
    }

    /// Remove the simulation's virtual visit without backing anything up.
    pub(crate) fn cancel_simulation(&mut self, pending: PendingSimulation) {
        self.remove_virtual_visit(&pending.path);
    }

    /// Add one visit and the leaf's value to every node on `path`, flipping the sign at each ply.
    ///
    /// `leaf_value` scores the leaf node, from its side to move. Return the value
    /// from this node's perspective.
    fn back_up(&mut self, path: &[usize], leaf_value: impl FnOnce(&mut Node) -> f32) -> f32 {
        let value = match path.split_first() {
            Some((&child_index, remaining_path)) => -self.children[child_index]
                .1
                .back_up(remaining_path, leaf_value),
            None => leaf_value(self),
        };

        self.visit_count += 1;
        self.value_sum += value;

        value
    }

    fn add_virtual_visit(&mut self, path: &[usize]) {
        self.virtual_visits += 1;

        if let Some((&child_index, remaining_path)) = path.split_first() {
            self.children[child_index]
                .1
                .add_virtual_visit(remaining_path);
        }
    }

    fn remove_virtual_visit(&mut self, path: &[usize]) {
        debug_assert!(self.virtual_visits > 0);
        self.virtual_visits -= 1;

        if let Some((&child_index, remaining_path)) = path.split_first() {
            self.children[child_index]
                .1
                .remove_virtual_visit(remaining_path);
        }
    }
}

/// PUCT child-selection rule with a validated exploration constant.
///
/// A child's score is `-Q + c_puct * P * sqrt(N_parent + 1) / (1 + N_child)`, where `Q`
/// is the child's mean value from its own side-to-move perspective, so `-Q` is the
/// parent's view. Visit counts include virtual visits, and each virtual visit counts
/// as a win for the child (a loss for the parent), which steers concurrent selections
/// apart. An unvisited child has `Q = 0`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Puct {
    c_puct: f32,
}

impl Puct {
    /// Accept a positive, finite exploration constant.
    pub fn try_new(c_puct: f32) -> Result<Self, SearchSettingsError> {
        if !c_puct.is_finite() || c_puct <= 0.0 {
            return Err(SearchSettingsError(
                "c_puct must be positive and finite".to_owned(),
            ));
        }

        Ok(Self { c_puct })
    }

    /// Return the index of the child with the highest score; the first wins ties.
    ///
    /// Return `None` when no child has a comparable score: the node is not expanded,
    /// or every score is NaN because the predictor returned non-finite priors.
    fn select_child(self, node: &Node) -> Option<usize> {
        let parent_sqrt = ((node.visit_count + node.virtual_visits + 1) as f32).sqrt();
        let mut best_index = None;
        let mut best_score = f32::NEG_INFINITY;

        for (index, (_, child)) in node.children.iter().enumerate() {
            let effective_visits = child.visit_count + child.virtual_visits;

            let effective_value = if effective_visits == 0 {
                0.0
            } else {
                (child.value_sum + child.virtual_visits as f32) / effective_visits as f32
            };

            let q_score = -effective_value;
            let u_score = self.c_puct * child.prior * parent_sqrt / (1.0 + effective_visits as f32);
            let score = q_score + u_score;

            if score > best_score {
                best_score = score;
                best_index = Some(index);
            }
        }

        best_index
    }
}

/// A selected leaf whose path holds one virtual visit.
///
/// Only a `Node::finish_*` call or `Node::cancel_simulation` removes that visit, so
/// every path that begins a simulation must hand the token to one of them.
#[must_use = "a pending simulation holds a virtual visit until it is finished or cancelled"]
pub(crate) struct PendingSimulation {
    path: Vec<usize>,
}

/// The leaf one simulation reached.
pub(crate) struct SimulationLeaf<State> {
    /// Token that releases the leaf path's virtual visit.
    pub(crate) pending: PendingSimulation,
    /// Position at the leaf.
    pub(crate) state: State,
    /// Exact value when the leaf ends the game; `None` means `state` needs a prediction.
    pub(crate) terminal_value: Option<f32>,
}

#[cfg(test)]
mod tests {
    use super::Node;
    use super::Puct;
    use crate::game::PolicyValuePrediction;
    use crate::test_support::TestState;

    #[test]
    fn selected_child_becomes_the_next_search_root() {
        let mut selected = Node::new(0.7);
        selected.visit_count = 31;
        selected.value_sum = 12.5;
        selected.children = vec![(7, Node::new(0.8))].into_boxed_slice();

        let mut root = Node::new(1.0);
        root.children = vec![(3, Node::new(0.3)), (5, selected)].into_boxed_slice();

        let next_root = root
            .take_child_root(5)
            .expect("selected child should exist");

        assert_eq!(next_root.prior, 1.0);
        assert_eq!(next_root.visit_count, 31);
        assert_eq!(next_root.value_sum, 12.5);
        assert_eq!(next_root.children.len(), 1);
        assert_eq!(next_root.children[0].0, 7);
        assert_eq!(next_root.children[0].1.prior, 0.8);
    }

    #[test]
    fn reused_root_keeps_only_root_legal_children() {
        let child = |prior: f32, visit_count: u32, value_sum: f32| {
            let mut node = Node::new(prior);
            node.visit_count = visit_count;
            node.value_sum = value_sum;

            node
        };

        let mut root = Node::new(1.0);
        root.visit_count = 10;
        root.value_sum = -2.0;

        root.children = vec![
            (0, child(0.2, 3, 1.0)),
            (1, child(0.5, 6, -1.5)),
            (2, child(0.3, 0, 0.0)),
        ]
        .into_boxed_slice();

        root.retain_root_legal_children(&[0, 2]);

        let actions: Vec<usize> = root.children.iter().map(|(action, _)| *action).collect();
        assert_eq!(actions, vec![0, 2], "action 1 is not root-legal");

        assert_eq!(
            root.visit_count, 4,
            "the 6 visits through action 1 leave the root"
        );

        assert_eq!(
            root.value_sum, -3.5,
            "the root saw +1.5 through action 1 (negated child value), so it drops 1.5",
        );

        assert!((root.children[0].1.prior - 0.4).abs() < 1e-6, "0.2 / 0.5");
        assert!((root.children[1].1.prior - 0.6).abs() < 1e-6, "0.3 / 0.5");

        assert_eq!(
            root.children[0].1.visit_count, 3,
            "kept subtrees are unchanged"
        );

        root.retain_root_legal_children(&[]);

        assert!(
            root.children.is_empty(),
            "no legal child leaves the root unexpanded"
        );

        assert_eq!(root.visit_count, 1);
    }

    #[test]
    fn puct_rejects_nonpositive_and_nonfinite_constants() {
        assert!(Puct::try_new(1.5).is_ok());

        for c_puct in [0.0, -1.0, f32::NAN, f32::INFINITY] {
            assert!(
                Puct::try_new(c_puct).is_err(),
                "c_puct {c_puct} should be rejected",
            );
        }
    }

    #[test]
    fn pending_simulations_hold_virtual_visits_until_finished_or_cancelled() {
        let state = TestState { moves: 0 };
        let puct = Puct::try_new(1.5).expect("1.5 is a valid c_puct");
        let mut root = Node::new(1.0);
        root.expand_with_legal_actions(&[0, 1], |_| 0.5);

        let first = root
            .begin_simulation(state.clone(), puct)
            .expect("an expanded root should yield a leaf");

        let second = root
            .begin_simulation(state, puct)
            .expect("an expanded root should yield a leaf");

        assert_eq!(root.virtual_visits, 2);

        assert_eq!(
            first.pending.path,
            vec![0],
            "equal scores pick the first child"
        );

        assert_eq!(
            second.pending.path,
            vec![1],
            "the first leaf's virtual visit should steer the second selection away",
        );

        root.cancel_simulation(first.pending);

        let prediction = PolicyValuePrediction {
            policy: [0.5, 0.5],
            value: 0.25,
        };

        root.finish_simulation(second.pending, &second.state, &prediction);

        assert_eq!(root.virtual_visits, 0);

        assert!(
            root.children
                .iter()
                .all(|(_, child)| child.virtual_visits == 0)
        );

        assert_eq!(root.visit_count, 1, "only the finished simulation backs up");

        assert_eq!(
            root.value_sum, -0.25,
            "the root sees the leaf value from the other side"
        );

        let finished_leaf = &root.children[1].1;
        assert_eq!(finished_leaf.visit_count, 1);
        assert_eq!(finished_leaf.value_sum, 0.25);

        assert_eq!(
            finished_leaf.children.len(),
            2,
            "the prediction expands the leaf"
        );

        assert_eq!(root.children[0].1.visit_count, 0);
    }
}
