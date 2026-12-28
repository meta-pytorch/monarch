# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Go Text Protocol (GTP) coordinates and responses."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from .game import GoGame

_GTP_COLUMNS = "ABCDEFGHJKLMNOPQRSTUVWXYZ"


@dataclass(frozen=True)
class GtpCodec:
    """Convert flat top-left-origin actions and player IDs to Go Text Protocol.

    GTP vertices use bottom-origin row numbers and column letters that skip I.
    Pass is represented by pass_action; resignation is not a board action.
    """

    board_size: int
    pass_action: int
    players: tuple[tuple[int, str], ...] = ()

    @classmethod
    def for_game(cls, game: GoGame) -> GtpCodec:
        """Capture geometry, pass action, and the game's ordered player labels."""

        return cls(
            board_size=game.board_size,
            pass_action=game.pass_action,
            players=tuple(
                (player, game.player_label(player)) for player in game.players()
            ),
        )

    def action_to_vertex(self, action: int) -> str:
        """Encode a point or pass; an out-of-range action raises ValueError."""

        if action == self.pass_action:
            return "pass"

        if action < 0 or action >= self.pass_action:
            raise ValueError(f"action {action} is out of range")

        row, col = divmod(action, self.board_size)

        return f"{self._column_label(col)}{self.board_size - row}"

    def vertex_to_action(self, vertex: str) -> int:
        """Decode a case-insensitive point or pass; reject resign or bad vertices."""

        normalized = vertex.strip().upper()

        if normalized == "PASS":
            return self.pass_action

        if normalized == "RESIGN":
            raise ValueError("resign is not a board move")

        split_index = 0

        while split_index < len(normalized) and normalized[split_index].isalpha():
            split_index += 1

        if split_index == 0 or split_index == len(normalized):
            raise ValueError(f"invalid GTP vertex {vertex!r}")

        col = self._parse_column_label(normalized[:split_index])
        row = self.board_size - int(normalized[split_index:])

        if row < 0 or row >= self.board_size or col < 0 or col >= self.board_size:
            raise ValueError(f"GTP vertex {vertex!r} is out of range")

        return row * self.board_size + col

    def player_label(self, player: int) -> str:
        """Return the captured label for an ID; unknown players raise ValueError."""

        for candidate, label in self.players:
            if candidate == player:
                return label

        raise ValueError(f"unknown Go player {player}")

    def player_label_for_move(self, move_index: int) -> str:
        """Alternate player labels by zero-based ply; require exactly two players."""

        if len(self.players) != 2:
            raise RuntimeError("GTP codec has no player labels")

        return self.players[move_index % 2][1]

    @staticmethod
    def _column_label(col: int) -> str:
        """Encode a non-negative column in GTP's alphabet, skipping I."""

        label = ""
        value = col

        while True:
            label = _GTP_COLUMNS[value % len(_GTP_COLUMNS)] + label
            value = (value // len(_GTP_COLUMNS)) - 1

            if value < 0:
                return label

    @staticmethod
    def _parse_column_label(label: str) -> int:
        """Decode uppercase GTP column letters; invalid letters raise ValueError."""

        value = 0

        for character in label:
            if character not in _GTP_COLUMNS:
                raise ValueError(f"invalid GTP column label {label!r}")

            value = (value * len(_GTP_COLUMNS)) + _GTP_COLUMNS.index(character) + 1

        return value - 1


@dataclass(frozen=True)
class GtpResponse:
    """Parsed GTP response with command ID, success flag, and multiline payload."""

    command_id: int
    success: bool
    payload: str

    @classmethod
    def from_lines(cls, lines: Sequence[str]) -> GtpResponse:
        """Decode response lines without the blank terminator.

        Require '=' or '?' and a numeric command ID on the first line;
        malformed headers raise ValueError. Strip surrounding payload whitespace.
        """

        if not lines or not lines[0] or lines[0][0] not in "=?":
            raise ValueError(f"invalid GTP response: {lines}")

        header = lines[0]
        cursor = 1

        while cursor < len(header) and header[cursor].isdigit():
            cursor += 1

        if cursor == 1:
            raise ValueError(f"GTP response has no command id: {header!r}")

        payload_lines = [header[cursor:].lstrip(), *lines[1:]]

        return cls(
            command_id=int(header[1:cursor]),
            success=header[0] == "=",
            payload="\n".join(payload_lines).strip(),
        )
