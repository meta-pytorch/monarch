/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 * All rights reserved.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

//! One game's search: leaf selection, prediction requests, and backups.
//!
//! `SearchTree::select` and `SearchTree::apply_prediction` let a driver run predictions
//! however it likes; the self-play engine workers do this for many trees at
//! once. `SearchTree::search` is the blocking driver the GTP and UCI engines
//! use: it calls a predictor closure until a `SearchLimit`.

use std::num::NonZeroUsize;
use std::time::Duration;
use std::time::Instant;

use rand::SeedableRng;
use rand::rngs::StdRng;

use crate::game::GameState;
use crate::game::ModelPrediction;
use crate::game::SearchSettingsError;
use crate::policy;
use crate::policy::RootSummary;
use crate::tree::Node;
use crate::tree::PendingSimulation;
use crate::tree::Puct;
use crate::tree::SimulationLeaf;

/// Identifies one prediction a `SearchTree` is waiting for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeafId(u64);

impl LeafId {
    /// Return the identifier as a number, for error messages.
    pub fn get(self) -> u64 {
        self.0
    }
}

/// A position to predict and the identifier its prediction must return with.
pub struct LeafRequest<State> {
    /// Identifier to pass to `SearchTree::apply_prediction` with the prediction.
    pub id: LeafId,
    /// Position to predict.
    pub state: State,
}

/// The outcome of one `SearchTree::select` call.
pub enum Selected<State> {
    /// Predict this position, then call `apply_prediction` with it.
    Request(LeafRequest<State>),
    /// The selected leaf ended the game and was backed up; one visit completed.
    BackedUp,
    /// The root prediction is in flight; nothing can be selected until it returns.
    AwaitingRoot,
}

/// What `SearchTree::apply_prediction` did with a prediction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Applied {
    /// The prediction expanded the root over the root legal actions.
    Root,
    /// The prediction finished a leaf; one visit completed.
    Leaf,
}

/// A prediction identifier that matches no pending request.
#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("no pending prediction has id {}", .0.get())]
pub struct UnknownLeaf(pub LeafId);

/// Return a deterministic random source for `SearchTree::search` and `SearchTree::summarize`.
pub fn seeded_rng(seed: u64) -> StdRng {
    StdRng::seed_from_u64(seed)
}

#[derive(Clone, Copy)]
/// Stop search at a fixed visit count or an absolute monotonic deadline.
pub enum SearchLimit {
    /// Absolute monotonic deadline, checked between leaf batches.
    Deadline(Instant),
    /// Exact number of additional visits.
    Visits(NonZeroUsize),
}

impl SearchLimit {
    /// Return the next batch size after `visits_completed` visits, or None when search must stop.
    ///
    /// A deadline always allows the first batch.
    fn next_batch_size(self, visits_completed: usize, leaf_parallelism: usize) -> Option<usize> {
        match self {
            Self::Deadline(deadline) => {
                (visits_completed == 0 || Instant::now() < deadline).then_some(leaf_parallelism)
            }
            Self::Visits(visits) => visits
                .get()
                .checked_sub(visits_completed)
                .filter(|remaining| *remaining > 0)
                .map(|remaining| remaining.min(leaf_parallelism)),
        }
    }
}

/// How one blocking `SearchTree::search` call selects, batches, stops, and picks a move.
#[derive(Clone, Copy)]
pub struct SearchSettings {
    /// PUCT child-selection rule.
    pub puct: Puct,
    /// Fixed visit budget or deadline.
    pub limit: SearchLimit,
    /// Leaves per predictor batch; one is plain sequential search.
    pub leaf_parallelism: NonZeroUsize,
    /// Temperature for the returned move; zero takes the most visited action.
    pub action_temperature: f32,
}

/// One root search and the work it measured, including root expansion.
pub struct SearchOutcome {
    /// Root summary after the search.
    pub summary: RootSummary,
    /// Search visits completed, including terminal leaves.
    pub visits_completed: usize,
    /// Wall time from the start of the call to the summary.
    pub elapsed: Duration,
    /// Predictor calls.
    pub inference_batches: usize,
    /// Positions sent to the predictor.
    pub inference_items: usize,
    /// Largest predictor batch.
    pub max_inference_batch_size: usize,
}

/// Predictor calls made by one search.
#[derive(Default)]
struct InferenceCounts {
    batches: usize,
    items: usize,
    max_batch: usize,
}

/// One game's position, its search tree, and the predictions the tree waits for.
///
/// The root expands from its own prediction over `root_legal_actions`, which may
/// be narrower than the state's legal actions. Leaves wait with a virtual visit
/// on their path, so several can be in flight at once and still spread across
/// the tree. Visits count backed-up leaves since the last `advance`; the root
/// expansion is not a visit.
pub struct SearchTree<State> {
    state: State,
    root_legal_actions: Vec<usize>,
    root: Node,
    root_request: Option<LeafId>,
    pending: Vec<(LeafId, PendingSimulation)>,
    visits_completed: usize,
    next_id: u64,
}

impl<State: GameState> SearchTree<State> {
    /// Start an unexpanded search of `state` whose root may play only `root_legal_actions`.
    pub fn new(state: State, root_legal_actions: Vec<usize>) -> Self {
        Self {
            state,
            root_legal_actions,
            root: Node::new(1.0),
            root_request: None,
            pending: Vec::new(),
            visits_completed: 0,
            next_id: 0,
        }
    }

    /// Return the searched position.
    pub fn state(&self) -> &State {
        &self.state
    }

    /// Return the actions the root may play.
    pub fn root_legal_actions(&self) -> &[usize] {
        &self.root_legal_actions
    }

    /// Return the search tree.
    pub fn root(&self) -> &Node {
        &self.root
    }

    /// Return whether the root has children to search.
    pub fn is_expanded(&self) -> bool {
        !self.root.children.is_empty()
    }

    /// Return whether the root prediction is in flight.
    pub fn is_awaiting_root(&self) -> bool {
        self.root_request.is_some()
    }

    /// Return how many leaf predictions are in flight, not counting the root's.
    pub fn pending_leaves(&self) -> usize {
        self.pending.len()
    }

    /// Return the leaves backed up since the last `advance`.
    pub fn visits_completed(&self) -> usize {
        self.visits_completed
    }

    /// Request the root prediction if the root is unexpanded, or select one leaf.
    ///
    /// A terminal leaf is backed up at once. Any other leaf keeps a virtual visit
    /// until `apply_prediction` or `cancel_pending` releases it. PUCT errors propagate.
    pub fn select(&mut self, puct: Puct) -> Result<Selected<State>, State::Error> {
        if self.root_request.is_some() {
            return Ok(Selected::AwaitingRoot);
        }

        if !self.is_expanded() {
            let id = self.take_id();
            self.root_request = Some(id);

            return Ok(Selected::Request(LeafRequest {
                id,
                state: self.state.clone(),
            }));
        }

        let SimulationLeaf {
            pending,
            state,
            terminal_value,
        } = self.root.begin_simulation(self.state.clone(), puct)?;

        if let Some(value) = terminal_value {
            self.root.finish_terminal_simulation(pending, value);
            self.visits_completed += 1;

            return Ok(Selected::BackedUp);
        }

        let id = self.take_id();
        self.pending.push((id, pending));

        Ok(Selected::Request(LeafRequest { id, state }))
    }

    /// Apply the prediction for request `id`, whose position was `state`.
    ///
    /// The root prediction expands the root over the root legal actions; a leaf
    /// prediction expands the leaf and backs its value up the path.
    pub fn apply_prediction<Prediction: ModelPrediction>(
        &mut self,
        id: LeafId,
        state: &State,
        prediction: &Prediction,
    ) -> Result<Applied, UnknownLeaf> {
        if self.root_request == Some(id) {
            self.root_request = None;

            self.root
                .expand_with_legal_actions(&self.root_legal_actions, |action| {
                    prediction.prior(action)
                });

            return Ok(Applied::Root);
        }

        let index = self
            .pending
            .iter()
            .position(|(pending_id, _)| *pending_id == id)
            .ok_or(UnknownLeaf(id))?;

        let (_, simulation) = self.pending.swap_remove(index);
        self.root.finish_simulation(simulation, state, prediction);
        self.visits_completed += 1;

        Ok(Applied::Leaf)
    }

    /// Drop every in-flight request and release the virtual visits of pending leaves.
    pub fn cancel_pending(&mut self) {
        self.root_request = None;

        for (_, simulation) in self.pending.drain(..) {
            self.root.cancel_simulation(simulation);
        }
    }

    /// Mix Dirichlet noise into the expanded root's priors; see `Node::apply_root_noise`.
    pub fn apply_root_noise(
        &mut self,
        alpha: f64,
        epsilon: f32,
        rng: &mut StdRng,
    ) -> Result<(), SearchSettingsError> {
        self.root.apply_root_noise(alpha, epsilon, rng)
    }

    /// Choose an action over the root legal actions; see `policy::summarize`.
    pub fn summarize(&self, action_temperature: f32, rng: &mut StdRng) -> RootSummary {
        policy::summarize(
            self.root.visit_counts(self.state.action_count()),
            self.root.value(),
            &self.root_legal_actions,
            action_temperature,
            rng,
        )
    }

    /// Move to `next_state`, reached by `action`, and return whether the searched subtree was kept.
    ///
    /// Any in-flight request is cancelled first. With `reuse_subtree`, an expanded
    /// child becomes the new root, keeping only children in `root_legal_actions`;
    /// otherwise the new root is unexpanded.
    pub fn advance(
        &mut self,
        action: usize,
        next_state: State,
        root_legal_actions: Vec<usize>,
        reuse_subtree: bool,
    ) -> bool {
        self.cancel_pending();
        let root = std::mem::replace(&mut self.root, Node::new(1.0));

        let next_root = reuse_subtree
            .then(|| root.take_child_root(action))
            .flatten();

        let reused = next_root.is_some();

        self.root = next_root.unwrap_or_else(|| Node::new(1.0));
        self.root.retain_root_legal_children(&root_legal_actions);
        self.state = next_state;
        self.root_legal_actions = root_legal_actions;
        self.visits_completed = 0;

        reused
    }

    /// Search with a predictor closure until `settings.limit`, then summarize the root.
    ///
    /// An unexpanded root is predicted first, alone. Each later batch holds up to
    /// `leaf_parallelism` leaves, kept apart by virtual visits. A deadline is not
    /// an exact latency bound, because an in-flight batch must finish. On an
    /// error every pending leaf is cancelled, so the tree keeps no virtual visits.
    /// The tree is reused across calls; keep the predictor's model unchanged.
    pub fn search<Prediction: ModelPrediction>(
        &mut self,
        settings: SearchSettings,
        rng: &mut StdRng,
        mut predict: impl FnMut(&[State]) -> Result<Vec<Prediction>, State::Error>,
    ) -> Result<SearchOutcome, State::Error> {
        let started_at = Instant::now();

        if !settings.action_temperature.is_finite() || settings.action_temperature < 0.0 {
            return Err(State::invalid_input(
                "action temperatures must be finite and non-negative",
            ));
        }

        if self.state.is_terminal() {
            return Err(State::invalid_input("cannot search a terminal game"));
        }

        let mut counts = InferenceCounts::default();

        if !self.is_expanded() {
            self.run_batch(settings.puct, 1, &mut counts, &mut predict)?;
        }

        let first_visit = self.visits_completed;

        while let Some(batch_size) = settings.limit.next_batch_size(
            self.visits_completed - first_visit,
            settings.leaf_parallelism.get(),
        ) {
            self.run_batch(settings.puct, batch_size, &mut counts, &mut predict)?;
        }

        Ok(SearchOutcome {
            summary: self.summarize(settings.action_temperature, rng),
            visits_completed: self.visits_completed - first_visit,
            elapsed: started_at.elapsed(),
            inference_batches: counts.batches,
            inference_items: counts.items,
            max_inference_batch_size: counts.max_batch,
        })
    }

    /// Play `action` from the current state and return whether the searched subtree was kept.
    ///
    /// The new root may play every legal action of the next state. With
    /// `reuse_subtree`, an expanded chosen child becomes the root; otherwise the
    /// root is fresh. An illegal action or a terminal game leaves the tree unchanged.
    pub fn play(&mut self, action: usize, reuse_subtree: bool) -> Result<bool, State::Error> {
        if self.state.is_terminal() {
            return Err(State::invalid_input("cannot play in a terminal game"));
        }

        let next_state = self.state.step(action)?;
        let root_legal_actions = next_state.legal_actions();

        Ok(self.advance(action, next_state, root_legal_actions, reuse_subtree))
    }

    /// Select up to `batch_size` positions, predict them as one batch, and apply the predictions.
    ///
    /// Cancel every pending request on an error.
    fn run_batch<Prediction: ModelPrediction>(
        &mut self,
        puct: Puct,
        batch_size: usize,
        counts: &mut InferenceCounts,
        predict: &mut impl FnMut(&[State]) -> Result<Vec<Prediction>, State::Error>,
    ) -> Result<(), State::Error> {
        let result = self.select_and_predict(puct, batch_size, counts, predict);

        if result.is_err() {
            self.cancel_pending();
        }

        result
    }

    fn select_and_predict<Prediction: ModelPrediction>(
        &mut self,
        puct: Puct,
        batch_size: usize,
        counts: &mut InferenceCounts,
        predict: &mut impl FnMut(&[State]) -> Result<Vec<Prediction>, State::Error>,
    ) -> Result<(), State::Error> {
        let mut requests: Vec<LeafRequest<State>> = Vec::with_capacity(batch_size);

        for _ in 0..batch_size {
            match self.select(puct)? {
                Selected::Request(request) => requests.push(request),
                Selected::BackedUp => {}
                Selected::AwaitingRoot => break,
            }
        }

        if requests.is_empty() {
            return Ok(());
        }

        let states: Vec<State> = requests
            .iter()
            .map(|request| request.state.clone())
            .collect();

        counts.batches += 1;
        counts.items += states.len();
        counts.max_batch = counts.max_batch.max(states.len());

        let predictions = predict(&states)?;

        if predictions.len() != requests.len() {
            return Err(State::invalid_input(format!(
                "predictor returned {} predictions, expected {}",
                predictions.len(),
                requests.len(),
            )));
        }

        for (request, prediction) in requests.iter().zip(&predictions) {
            self.apply_prediction(request.id, &request.state, prediction)
                .map_err(|error| State::invalid_input(error.to_string()))?;
        }

        Ok(())
    }

    fn take_id(&mut self) -> LeafId {
        let id = LeafId(self.next_id);
        self.next_id += 1;

        id
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use super::Applied;
    use super::SearchLimit;
    use super::SearchSettings;
    use super::SearchTree;
    use super::Selected;
    use super::seeded_rng;
    use crate::game::PolicyValuePrediction;
    use crate::test_support::TestError;
    use crate::test_support::TestState;
    use crate::test_support::predict_test_states;
    use crate::tree::Puct;

    const UNIFORM: PolicyValuePrediction<2> = PolicyValuePrediction {
        policy: [0.5, 0.5],
        value: 0.0,
    };

    fn puct() -> Puct {
        Puct::try_new(1.5).expect("1.5 is a valid c_puct")
    }

    fn expanded_search() -> SearchTree<TestState> {
        let mut search = SearchTree::new(TestState { moves: 0 }, vec![0, 1]);

        let Ok(Selected::Request(root)) = search.select(puct()) else {
            panic!("an unexpanded root should request its prediction");
        };

        assert!(matches!(search.select(puct()), Ok(Selected::AwaitingRoot)));

        assert_eq!(
            search.apply_prediction(root.id, &root.state, &UNIFORM).ok(),
            Some(Applied::Root)
        );

        search
    }

    #[test]
    fn pending_leaves_hold_virtual_visits_until_applied() {
        let mut search = expanded_search();

        let requests: Vec<_> = (0..2)
            .map(|_| match search.select(puct()) {
                Ok(Selected::Request(request)) => request,
                _ => panic!("an expanded nonterminal tree should request a leaf"),
            })
            .collect();

        assert_eq!(search.root().virtual_visits(), 2);
        assert_eq!(search.pending_leaves(), 2);

        for request in &requests {
            assert_eq!(
                search
                    .apply_prediction(request.id, &request.state, &UNIFORM)
                    .ok(),
                Some(Applied::Leaf)
            );
        }

        assert_eq!(search.root().virtual_visits(), 0);
        assert_eq!(search.visits_completed(), 2);

        assert!(
            search
                .apply_prediction(requests[0].id, &requests[0].state, &UNIFORM)
                .is_err(),
            "an applied request is no longer pending"
        );
    }

    #[test]
    fn cancel_releases_virtual_visits_without_backing_up() {
        let mut search = expanded_search();
        assert!(matches!(search.select(puct()), Ok(Selected::Request(_))));

        search.cancel_pending();

        assert_eq!(search.root().virtual_visits(), 0);
        assert_eq!(search.root().visit_count, 0);
        assert_eq!(search.pending_leaves(), 0);
    }

    #[test]
    fn advance_keeps_the_searched_child_and_resets_visits() {
        let mut search = expanded_search();

        while search.visits_completed() < 8 {
            if let Ok(Selected::Request(request)) = search.select(puct()) {
                search
                    .apply_prediction(request.id, &request.state, &UNIFORM)
                    .expect("the request is pending");
            }
        }

        let action = search.summarize(0.0, &mut seeded_rng(0)).action;

        let child_visits = search
            .root()
            .children
            .iter()
            .find(|(child_action, _)| *child_action == action)
            .map(|(_, child)| child.visit_count)
            .expect("the chosen action is a root child");

        assert!(search.advance(action, TestState { moves: 1 }, vec![0, 1], true));

        assert_eq!(search.root().visit_count, child_visits);
        assert_eq!(search.visits_completed(), 0);
        assert!(!search.advance(0, TestState { moves: 2 }, vec![0, 1], false));

        assert!(
            !search.is_expanded(),
            "without reuse the new root is unexpanded"
        );
    }

    fn search_settings(visits: usize, leaf_parallelism: usize) -> SearchSettings {
        SearchSettings {
            puct: puct(),
            limit: SearchLimit::Visits(
                NonZeroUsize::new(visits).expect("tests search at least one visit"),
            ),
            leaf_parallelism: NonZeroUsize::new(leaf_parallelism)
                .expect("tests select at least one leaf per batch"),
            action_temperature: 0.0,
        }
    }

    fn fresh_tree() -> SearchTree<TestState> {
        SearchTree::new(TestState { moves: 0 }, vec![0, 1])
    }

    #[test]
    fn search_retains_visits_after_play() {
        let mut tree = fresh_tree();
        let mut rng = seeded_rng(0);

        let first = tree
            .search(search_settings(8, 1), &mut rng, predict_test_states)
            .expect("search should succeed");

        assert_eq!(first.visits_completed, 8);
        assert_eq!(tree.root().visit_count, 8);

        assert_eq!(
            (first.inference_batches, first.inference_items),
            (9, 9),
            "one root prediction plus one batch per visit at leaf parallelism 1"
        );

        assert!(
            tree.play(first.summary.action, true)
                .expect("the chosen action is legal"),
            "the searched child is kept"
        );

        let retained_visits = tree.root().visit_count;
        assert!(retained_visits > 0);

        let second = tree
            .search(search_settings(6, 4), &mut rng, predict_test_states)
            .expect("search should succeed");

        assert_eq!(second.visits_completed, 6);
        assert_eq!(tree.root().visit_count, retained_visits + 6);

        assert!(
            second.max_inference_batch_size <= 4,
            "batches hold at most leaf_parallelism leaves"
        );
    }

    #[test]
    fn search_errors_leave_no_virtual_visits() {
        let mut tree = fresh_tree();
        let mut rng = seeded_rng(0);

        tree.search(search_settings(1, 1), &mut rng, predict_test_states)
            .expect("search should succeed");

        let result =
            tree.search::<PolicyValuePrediction<2>>(search_settings(6, 4), &mut rng, |_| {
                Err(TestError("predictor failed".to_owned()))
            });

        assert_eq!(
            result.err().expect("callback error should propagate").0,
            "predictor failed"
        );

        let root = tree.root();
        assert_eq!(root.virtual_visits(), 0);

        assert!(
            root.children
                .iter()
                .all(|(_, child)| child.virtual_visits() == 0)
        );

        assert_eq!(root.visit_count, 1, "only the earlier visit is backed up");
    }

    #[test]
    fn play_without_reuse_resets_the_tree() {
        let mut tree = fresh_tree();

        tree.search(
            search_settings(4, 2),
            &mut seeded_rng(0),
            predict_test_states,
        )
        .expect("search should succeed");

        assert!(!tree.play(0, false).expect("action 0 is legal"));
        assert_eq!(tree.root().visit_count, 0);
        assert!(tree.play(2, true).is_err(), "action 2 is illegal");
    }
}
