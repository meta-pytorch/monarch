#!/usr/bin/env python3
# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

"""Fetch tests disabled via GitHub issues and write them to disabled_tests.txt.

Any open issue on meta-pytorch/monarch whose title begins with "DISABLED "
is treated as a disabled test.  The remainder of the title is the test name
as it appears in CI (a pytest node ID or structural prefix, or a cargo nextest
test path). For example, ``DISABLED python/tests/test_example.py`` disables
every pytest test collected from that file.

Run this script from the project root before running tests.
If the GitHub query fails, use the snapshot in disabled_tests_fallback.txt.

Outputs:
  disabled_tests.txt            -- one test name per line; read by conftest.py
  .config/nextest-filter.txt    -- filter expression for `cargo nextest run -E`
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path


_REPO = "meta-pytorch/monarch"
_DISABLED_TESTS_FILE = Path("disabled_tests.txt")
_FALLBACK_FILE = Path(__file__).with_name("disabled_tests_fallback.txt")
_NEXTEST_FILTER_FILE = Path(".config/nextest-filter.txt")


def _fetch_issue_page(
    request: urllib.request.Request,
) -> tuple[list[dict[str, object]], int] | None:
    for delay in (2, 5, None):
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                data = json.loads(response.read())
            if not isinstance(data, dict) or data.get("incomplete_results"):
                raise ValueError("GitHub issue search did not return a complete result")
            items = data.get("items")
            total_count = data.get("total_count")
            if not isinstance(items, list) or not isinstance(total_count, int):
                raise ValueError("invalid GitHub issue search response")
            return items, total_count
        except (OSError, http.client.HTTPException, ValueError) as error:
            if delay is None or (
                isinstance(error, urllib.error.HTTPError)
                and error.code not in (403, 429, 500, 502, 503, 504)
            ):
                print(
                    f"Warning: could not fetch GitHub issues: {error}", file=sys.stderr
                )
                return None
            time.sleep(delay)
    raise AssertionError("issue fetch did not complete")


def fetch_disabled_test_names_with_status() -> tuple[list[str], bool]:
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    # PyTorch's reusable Linux workflows expose secrets with a SECRET_ prefix.
    token = os.environ.get("GITHUB_TOKEN") or os.environ.get("SECRET_GITHUB_TOKEN")
    if token:
        headers["Authorization"] = f"Bearer {token}"

    issues: list[dict[str, object]] = []
    page = 1
    while True:
        url = (
            f"https://api.github.com/search/issues"
            f"?q=repo:{_REPO}+is:open+is:issue+DISABLED+in:title"
            f"&per_page=100&page={page}"
        )
        req = urllib.request.Request(url, headers=headers)
        result = _fetch_issue_page(req)
        if result is None:
            return [], False

        batch, total_count = result
        issues.extend(batch)
        if len(issues) >= total_count or len(batch) < 100:
            break
        page += 1

    return (
        [
            issue["title"][len("DISABLED ") :].strip()  # type: ignore[index]
            for issue in issues
            if isinstance(issue.get("title"), str)
            and str(issue["title"]).startswith("DISABLED ")
        ],
        True,
    )


def fetch_disabled_test_names() -> list[str]:
    names, _ = fetch_disabled_test_names_with_status()
    return names


def write_disabled_tests(names: list[str], *, force: bool = False) -> None:
    if _DISABLED_TESTS_FILE.exists() and not force:
        print(
            f"Skipping write: {_DISABLED_TESTS_FILE} already exists (override active)."
        )
        return
    _DISABLED_TESTS_FILE.write_text("\n".join(names) + ("\n" if names else ""))
    if names:
        print(f"Wrote {len(names)} disabled test(s) to {_DISABLED_TESTS_FILE}:")
        for name in names:
            print(f"  {name}")
    else:
        print(f"No disabled tests found; wrote empty {_DISABLED_TESTS_FILE}.")


def _nextest_predicate(name: str) -> str:
    """Build a nextest filter predicate for one test name.

    The nextest CI output format is "<binary> <test_path>", e.g.
    "hyperactor proc::tests::test_child_lifecycle".  When a name has
    exactly one space and the part before the space contains no "::",
    treat it as "<binary> <test_path>" and emit:
        binary(binary_name) and test(test_path)

    Otherwise emit a plain substring match:
        test(name)
    """
    parts = name.split(" ", 1)
    if len(parts) == 2 and "::" not in parts[0]:
        binary, test_path = parts
        return f"binary({binary}) and test({test_path})"
    return f"test({name})"


def write_nextest_filter(names: list[str], *, force: bool = False) -> None:
    """Write the nextest -E filter expression to .config/nextest-filter.txt.

    CI scripts read this file and pass the value to `cargo nextest run -E`.
    When there are no disabled tests the file contains "all()" so the -E
    flag can be unconditional.
    """
    if _NEXTEST_FILTER_FILE.exists() and not force:
        print(
            f"Skipping write: {_NEXTEST_FILTER_FILE} already exists (override active)."
        )
        return
    if names:
        predicates = " | ".join(_nextest_predicate(n) for n in names)
        expr = f"not ({predicates})"
        print(f"Wrote {_NEXTEST_FILTER_FILE}: {expr}")
    else:
        expr = "all()"

    _NEXTEST_FILTER_FILE.write_text(expr + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--force",
        action="store_true",
        help="Overwrite existing override files instead of skipping them.",
    )
    args = parser.parse_args()

    if (
        not args.force
        and _DISABLED_TESTS_FILE.exists()
        and _NEXTEST_FILTER_FILE.exists()
    ):
        print("Using existing disabled-test overrides.")
        return

    names, fetched = fetch_disabled_test_names_with_status()
    if not fetched:
        try:
            lines = _FALLBACK_FILE.read_text(encoding="utf-8").splitlines()
        except OSError as error:
            parser.exit(1, f"Could not read disabled-test snapshot: {error}\n")
        names = [
            name
            for line in lines
            if (name := line.strip()) and not name.startswith("#")
        ]
        print(
            f"Warning: using {_FALLBACK_FILE.name} after the failed GitHub fetch.",
            file=sys.stderr,
        )
    elif names:
        print(f"Found {len(names)} disabled test(s) from GitHub issues:")
        for name in names:
            print(f"  {name}")
    else:
        print("No disabled tests found in GitHub issues.")
    write_disabled_tests(names, force=args.force)
    write_nextest_filter(names, force=args.force)


if __name__ == "__main__":
    main()
