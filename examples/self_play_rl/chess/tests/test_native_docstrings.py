# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import doctest
import unittest

from self_play_rl.chess import _native


class NativeDocstringsTest(unittest.TestCase):
    def test_examples_match_the_code(self) -> None:
        """Run the ``>>>`` examples in the Rust docs that Python can see."""

        parser = doctest.DocTestParser()

        for name in ("ChessSearchTree", "encode_random_positions"):
            with self.subTest(name=name):
                # A closing Markdown fence would read as expected output.
                docs = getattr(_native, name).__doc__.replace("```", "")
                examples = parser.get_doctest(docs, dict(vars(_native)), name, None, 0)
                results = doctest.DocTestRunner().run(examples)
                self.assertGreater(results.attempted, 0)
                self.assertEqual(0, results.failed)
