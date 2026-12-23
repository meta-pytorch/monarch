# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import unittest

import torch
import torch.nn as nn
from self_play_rl.model_weights import ModelWeightExporter


class ModelWeightExporterTest(unittest.TestCase):
    """Verify fixed buffer identity, version parity, and independent snapshot bytes."""

    def setUp(self) -> None:
        """Allocate a tiny model and the two persistent RDMA weight sources."""

        self.model = nn.Linear(2, 2)
        self.exporter = ModelWeightExporter(
            self.model, hidden_size=2, residual_blocks=1
        )

    def test_alternates_two_persistent_sources(self) -> None:
        """Consecutive publications reuse fixed handles selected by version parity."""

        catalog = self.exporter.catalog

        for version in range(10, 16):
            with torch.no_grad():
                self.model.weight.fill_(version)

            self.exporter.stage(self.model, version)
            self.exporter.acknowledge(version)
            self.assertIs(self.exporter.catalog, catalog)
            self.assertIs(
                catalog.source_for_version(version), catalog.slots[version % 2]
            )
            torch.testing.assert_close(
                self.exporter._slots[version % 2].storage["weight"],
                self.model.weight,
            )

    def test_staging_does_not_modify_the_other_snapshot(self) -> None:
        """Learner updates and the next snapshot do not alter the previous slot."""

        self.exporter.stage(self.model, 10)
        self.exporter.acknowledge(10)
        previous = self.exporter._slots[0].storage["weight"].clone()

        with torch.no_grad():
            self.model.weight.add_(1)

        self.exporter.stage(self.model, 11)
        torch.testing.assert_close(self.exporter._slots[0].storage["weight"], previous)
        torch.testing.assert_close(
            self.exporter._slots[1].storage["weight"], self.model.weight
        )

    def test_rejects_nonconsecutive_versions(self) -> None:
        """Reject repeats, regressions, and gaps that could overwrite the latest slot."""

        self.exporter.stage(self.model, 10)
        self.exporter.acknowledge(10)

        for version in (10, 9, 12):
            with self.subTest(version=version):
                with self.assertRaisesRegex(ValueError, "must follow"):
                    self.exporter.stage(self.model, version)

    def test_first_version_can_be_a_restored_checkpoint(self) -> None:
        """A restored odd checkpoint starts in slot one without publishing predecessors."""

        self.exporter.stage(self.model, 2695)
        torch.testing.assert_close(
            self.exporter._slots[1].storage["weight"], self.model.weight
        )
        self.exporter.acknowledge(2695)
        self.exporter.stage(self.model, 2696)

    def test_staging_requires_acknowledgement_of_the_previous_version(self) -> None:
        """The slot of version v - 1 is reused only after readers acknowledge v."""

        self.exporter.stage(self.model, 10)

        with self.assertRaisesRegex(RuntimeError, "must be acknowledged"):
            self.exporter.stage(self.model, 11)

        self.exporter.acknowledge(10)
        self.exporter.acknowledge(10)
        self.exporter.stage(self.model, 11)
