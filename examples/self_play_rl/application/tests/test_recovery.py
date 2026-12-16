# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Retry decisions of RetryBudget from durable checkpoint progress."""

import unittest

from self_play_rl.application.recovery import RetryBudget, RetryBudgetExhausted

CAUSE = RuntimeError("attempt failed")


def _retry(budget: RetryBudget, progress: tuple[int, int]) -> None:
    """Record a failure and check it at the same progress, as in-process recovery does."""

    budget.record_failure(progress)
    budget.check(progress, CAUSE)


class RetryBudgetTest(unittest.TestCase):
    def test_first_failure_at_progress_is_retried(self) -> None:
        _retry(RetryBudget("learner"), (3, 30))

    def test_second_failure_at_same_progress_is_refused(self) -> None:
        budget = RetryBudget("learner")
        _retry(budget, (3, 30))

        with self.assertRaisesRegex(
            RetryBudgetExhausted,
            r"learner failed again without durable checkpoint progress at \(3, 30\)",
        ) as raised:
            _retry(budget, (3, 30))

        self.assertIs(raised.exception.__cause__, CAUSE)

    def test_new_progress_resets_the_budget(self) -> None:
        budget = RetryBudget("learner")
        _retry(budget, (3, 30))
        _retry(budget, (4, 40))

        with self.assertRaises(RetryBudgetExhausted):
            _retry(budget, (4, 40))
