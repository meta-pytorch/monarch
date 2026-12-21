# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Offline help for Monarch commands, guides, and public Python APIs."""

from __future__ import annotations

import argparse
import inspect
import sys
import textwrap
from collections.abc import Mapping, Sequence
from difflib import get_close_matches
from importlib import import_module, resources

_GUIDES = (
    "actors",
    "endpoints",
    "meshes",
    "jobs",
    "remote-mount",
    "gather-mount",
    "telemetry",
)
_MODULES = (
    "monarch.actor",
    "monarch.job",
    "monarch.config",
    "monarch.rdma",
    "monarch.spmd",
)


def help_epilog() -> str:
    """Show how to look up a command, guide, or Python API."""
    return f"""Guides  {", ".join(_GUIDES)}
Python  {", ".join(_MODULES)}

monarch help context use
monarch help jobs
monarch help monarch.actor.ProcMesh.spawn"""


def _help_hint(name: str, choices: Sequence[str], parent: str = "") -> str:
    if not name.startswith("_"):
        public = [choice for choice in choices if not choice.startswith("_")]
        # A transposition in a three-letter name like "job" scores 2/3.
        matches = get_close_matches(name, public, n=1, cutoff=2 / 3)
        if matches:
            topic = f"{parent}.{matches[0]}" if parent else matches[0]
            return f"Did you mean 'monarch help {topic}'?"
    if parent:
        return f"Try 'monarch help {parent}'."
    return "Run 'monarch help' to list topics."


def _api_help(name: str) -> str:
    module_name = next(
        (m for m in _MODULES if name == m or name.startswith(m + ".")), "monarch"
    )
    api = import_module(module_name)
    if name == module_name:
        exports = textwrap.fill(" ".join(sorted(api.__all__)), width=78)
        return f"{module_name}\n{exports}"

    symbol, dot, member = name.removeprefix(module_name + ".").partition(".")
    if symbol not in api.__all__ or symbol.startswith("_"):
        choices = list(api.__all__)
        if module_name == "monarch":
            choices.extend(m.removeprefix("monarch.") for m in _MODULES)
        hint = _help_hint(symbol, choices, module_name)
        raise ValueError(f"unknown API {name!r}. {hint}")
    obj = getattr(api, symbol)
    if dot:
        if (
            not inspect.isclass(obj)
            or member.startswith("_")
            or not hasattr(obj, member)
        ):
            choices = dir(obj) if inspect.isclass(obj) else []
            hint = _help_hint(member, choices, f"{module_name}.{symbol}")
            raise ValueError(f"unknown public member {name!r}. {hint}")
        obj = getattr(obj, member)

    try:
        signature = str(inspect.signature(obj))
    except (TypeError, ValueError):
        # Properties and some native bindings have no inspectable signature.
        signature = ""
    doc = inspect.getdoc(obj) or "No docstring available."
    return f"{name}{signature}\n\n{doc}"


def show_help(
    parser: argparse.ArgumentParser,
    commands: Mapping[str, argparse.ArgumentParser],
    topic: Sequence[str],
) -> None:
    """Print a single help entry without dispatching a job command."""
    if not topic:
        parser.print_help()
        return
    name, *rest = topic
    if name in commands:
        # argparse handles nested commands and exits on --help. An exec
        # remainder can swallow the flag, so never dispatch the result.
        commands[name].parse_args([*rest, "--help"])
        parser.error("expected a command name or subcommand")
    if rest:
        parser.error("expected one guide or Python name")
    if name in _GUIDES:
        guide = resources.files("monarch.tools").joinpath("help", f"{name}.md")
        sys.stdout.write(guide.read_text(encoding="utf-8"))
    elif name == "monarch" or name.startswith("monarch."):
        try:
            sys.stdout.write(_api_help(name) + "\n")
        except (ValueError, ImportError) as error:
            parser.error(str(error))
    else:
        hint = _help_hint(name, [*commands, *_GUIDES, "monarch", *_MODULES])
        parser.error(f"unknown help topic {name!r}. {hint}")
