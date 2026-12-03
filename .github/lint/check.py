# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

# @noautodeps The lint script installs the pinned dependencies from requirements.txt.

from __future__ import annotations

import argparse
import difflib
import hashlib
import os
import re
import stat
import subprocess
import sys
from codecs import BOM_UTF8
from pathlib import Path
from tempfile import TemporaryDirectory

from ufmt import BlackConfig, Formatter, Sorter, ufmt_file, UfmtConfig, UsortConfig

PYTHON_SUFFIXES = {".py", ".pyi"}
PYFMT_SUFFIXES = PYTHON_SUFFIXES | {".tw", ".cinc", ".cconf"}
PYFMT_MAX_BYTES = 500_000

BSD_HEADER = (
    "Copyright (c) Meta Platforms, Inc. and affiliates.",
    "All rights reserved.",
    "",
    "This source code is licensed under the BSD-style license found in the",
    "LICENSE file in the root directory of this source tree.",
)
HASH_SUFFIXES = PYTHON_SUFFIXES | {".bash", ".cmake", ".mk", ".sh", ".tw"}
C_SUFFIXES = {
    ".c",
    ".cc",
    ".cpp",
    ".cu",
    ".cuh",
    ".cxx",
    ".h",
    ".hpp",
    ".hxx",
    ".rs",
}
JS_SUFFIXES = {".cjs", ".js", ".jsx", ".mjs", ".ts", ".tsx"}
VENDORED_NOTICE_SHA256 = {
    "rdmaxcel-sys/src/mlx5_ifc_subset.h": (
        "6abaff083213b768c70527b603e70f152e48dcfc73242f559439baed5fd1acb4"
    ),
}


def license_comment_prefixes(path: Path) -> tuple[str, ...]:
    """Return the supported license comment styles for a source file."""
    if path.suffix in HASH_SUFFIXES or path.name == "CMakeLists.txt":
        return ("#",)
    if path.suffix in C_SUFFIXES:
        return ("/*", "/**", "//")
    if path.suffix in JS_SUFFIXES:
        return ("/**", "/*", "//")
    if path.suffix == ".css":
        return ("/**", "/*")
    if path.suffix == ".bat":
        return ("@REM",)
    return ()


def apply_patch(path: Path, original: bytes, replacement: bytes, message: str) -> bool:
    """Replace a file atomically and preserve its permissions."""
    try:
        with TemporaryDirectory(dir=path.parent) as directory:
            staged = Path(directory) / "replacement"
            staged.write_bytes(replacement)
            if path.is_symlink() or path.read_bytes() != original:
                print(f"{path}: file changed during linting, rerun to apply the fix")
                return False
            staged.chmod(stat.S_IMODE(path.stat().st_mode))
            staged.replace(path)
    except OSError as error:
        print(f"{path}: could not apply lint fix: {error}")
        return False
    print(f"{path}: {message}")
    return True


def license_header_offset(path: Path, source: bytes) -> int:
    """Keep a UTF-8 BOM, executable shebang, and Python encoding cookie in place."""
    bom = len(BOM_UTF8) if source.startswith(BOM_UTF8) else 0
    head = source[bom:].split(b"\n", 2)
    first = head[0]
    end = 1 if first.startswith(b"#!") and not first.startswith(b"#![") else 0
    if path.suffix in PYTHON_SUFFIXES:
        cookie = rb"^[ \t\f]*#.*?coding[:=][ \t]*[-\w.]+"
        if re.match(cookie, first):
            end = 1
        elif len(head) > 1 and re.match(rb"^[ \t\f]*(?:#|\r?$)", first):
            if re.match(cookie, head[1]):
                end = 2
    return min(len(source), bom + sum(len(line) + 1 for line in head[:end]))


def license_notice(prefix: str, qualifier: str = "") -> str:
    """Render the BSD notice for a supported comment style."""
    line_prefix = " *" if prefix.startswith("/*") else prefix
    lines = (qualifier + BSD_HEADER[0], *BSD_HEADER[1:])
    notice = "\n".join(
        f"{line_prefix} {line}" if line else line_prefix for line in lines
    )
    if prefix.startswith("/*"):
        return f"{prefix}\n{notice}\n */"
    return notice


def check_license(
    path: Path, source: bytes, prefixes: tuple[str, ...], apply_patches: bool
) -> bool:
    """Check the notice and add a BSD header to files without an existing notice."""
    offset = license_header_offset(path, source)
    text = source[offset : offset + 4096].decode("utf-8", errors="replace")
    text = "\n".join(text.splitlines()).lstrip("\n") + "\n"
    if vendored := VENDORED_NOTICE_SHA256.get(path.as_posix()):
        notice, closing, _ = text.partition("\n */\n")
        if closing and hashlib.sha256(notice.encode()).hexdigest() == vendored:
            return True
        print(f"{path}: missing or modified vendored license header")
        return False

    if any(
        text.startswith(license_notice(prefix, qualifier) + "\n")
        for prefix in prefixes
        for qualifier in ("", "Portions ")
    ):
        return True

    existing_notice = rb"(?i)\b(?:copyright|copyleft|licen[cs]e[ds]?|all rights reserved)\b|spdx-|\xc2\xa9"
    if apply_patches and not re.search(existing_notice, source):
        newline = b"\r\n" if b"\r\n" in source[:4096] else b"\n"
        preamble, body = source[:offset], source[offset:]
        if preamble and preamble != BOM_UTF8 and not preamble.endswith(b"\n"):
            preamble += newline
        replacement = (
            preamble
            + license_notice(prefixes[0]).encode().replace(b"\n", newline)
            + newline
        )
        if body.strip():
            replacement += newline + body.lstrip(b"\r\n")
        return apply_patch(path, source, replacement, "added BSD license header")

    print(f"{path}: missing or incorrect BSD license header")
    return False


def check_rust(
    path: Path, source: bytes, toolchain: str, config: Path, apply_patches: bool
) -> bool:
    """Check the file with the same rustfmt edition fallback as Arc."""
    command = [
        "rustup",
        "run",
        toolchain,
        "rustfmt",
        "--config-path",
        str(config),
        "--unstable-features",
        "--skip-children",
        "--emit=stdout",
        "--quiet",
    ]
    first_error = b""
    # rustfmt handles crate-level skip attributes differently on stdin.
    with TemporaryDirectory() as directory:
        rust_input = Path(directory) / "input.rs"
        rust_input.write_bytes(source)
        for edition in ("2024", "2021", "2018", "2015"):
            result = subprocess.run(
                [*command, f"--edition={edition}", str(rust_input)], capture_output=True
            )
            if edition == "2024":
                first_error = result.stderr
            if result.returncode == 0:
                break
        else:
            error = first_error.replace(os.fsencode(rust_input), os.fsencode(path))
            print(f"{path}: rustfmt failed\n{error.decode(errors='replace')}")
            return False

    if source == result.stdout:
        return True
    if apply_patches and result.stdout and not result.stderr.startswith(b"error: "):
        return apply_patch(path, source, result.stdout, "formatted with rustfmt")
    print(f"{path}: rustfmt would reformat this file")
    diff = difflib.diff_bytes(
        difflib.unified_diff,
        source.splitlines(keepends=True),
        result.stdout.splitlines(keepends=True),
        os.fsencode(path),
        b"formatted",
    )
    print(b"".join(diff).decode("utf-8", errors="replace"), end="")
    return False


def check_python(
    path: Path, source: bytes, usort: UsortConfig, apply_patches: bool
) -> bool:
    """Check Python with the same formatter and import sorter as Arc."""
    result = ufmt_file(
        path,
        dry_run=True,
        diff=not apply_patches,
        return_content=apply_patches,
        black_config_factory=lambda _: BlackConfig(line_length=usort.line_length),
        usort_config_factory=lambda _: usort,
        ufmt_config_factory=lambda _path, _root: UfmtConfig(
            formatter=Formatter.ruff_api, sorter=Sorter.usort
        ),
    )
    if result.error:
        print(f"{path}: Python formatting failed: {result.error}")
        return False
    if not result.changed:
        return True
    if apply_patches and result.after is not None:
        return apply_patch(path, source, result.after, "formatted with pyfmt")
    print(f"{path}: pyfmt would reformat this file")
    print(result.diff, end="")
    return False


def main(toolchain: str, apply_patches: bool) -> int:
    """Check the NUL-delimited changed paths on stdin from the checkout root."""
    config_dir = Path(__file__).resolve().parent
    usort = UsortConfig()
    usort.update_from_config(config_dir / "python.toml")
    root = Path.cwd()

    clean = True
    for name in sys.stdin.buffer.read().split(b"\0"):
        path = Path(os.fsdecode(name))
        prefixes = license_comment_prefixes(path)
        if not prefixes and path.suffix not in PYFMT_SUFFIXES:
            continue
        if path.is_symlink() or not path.is_file():
            continue
        resolved = path.resolve()
        if not resolved.is_relative_to(root):
            print(f"{path}: select files inside the repository")
            clean = False
            continue
        path = resolved.relative_to(root)
        source = path.read_bytes()
        if not source or (
            path.suffix in PYTHON_SUFFIXES and not source.removeprefix(BOM_UTF8).strip()
        ):
            continue
        if prefixes:
            clean = check_license(path, source, prefixes, apply_patches) and clean
            if apply_patches:
                source = path.read_bytes()
        if path.suffix == ".rs" and ".claude" not in path.parts:
            clean = (
                check_rust(
                    path, source, toolchain, config_dir / "rustfmt.toml", apply_patches
                )
                and clean
            )
        elif path.suffix in PYFMT_SUFFIXES and len(source) <= PYFMT_MAX_BYTES:
            clean = check_python(path, source, usort, apply_patches) and clean
    if clean:
        return 0
    print("\nRun `bash scripts/lint.sh` from the repository root to reproduce locally.")
    print("Use `bash scripts/lint.sh -a` to apply available fixes.")
    return 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("toolchain")
    parser.add_argument("--apply-patches", action="store_true")
    args = parser.parse_args()
    sys.exit(main(args.toolchain, args.apply_patches))
