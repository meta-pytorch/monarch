# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any

from monarch._rust_bindings.monarch_extension.mesh_admin_tui import (
    run as run_mesh_admin_tui,
)
from monarch._rust_bindings.monarch_extension.trace import export_profile
from monarch._src.job._telemetry_query_client import DEFAULT_QUERY_TIMEOUT_SEC
from monarch._src.job.job import job_load
from monarch._src.job.persisted_telemetry import format_instances, open_persisted_engine
from monarch.actor import shutdown_context
from monarch.monarch_dashboard.server.app import start_telemetry_servers
from monarch.monarch_dashboard.server.query_engine_adapter import QueryEngineAdapter
from monarch.tools._help import help_epilog, show_help
from monarch.tools.commands import (
    apply_job,
    context_create,
    context_ls,
    context_rm,
    context_use,
    debug,
    exec_on_job,
    load_current_job,
    shell_on_job,
)
from monarch.tools.debug_env import _get_debug_server_host, _get_debug_server_port

_DEFAULT_DASHBOARD_PORT: int = 8265


def _parse_duration(value: str) -> float:
    match = re.fullmatch(
        r"\s*(\d+(?:\.\d*)?|\.\d+)\s*(ms|s|m|h)\s*",
        value,
    )
    if match is None:
        raise argparse.ArgumentTypeError(
            "duration must be a positive number followed by ms, s, m, or h"
        )

    duration = (
        float(match.group(1))
        * {
            "ms": 0.001,
            "s": 1.0,
            "m": 60.0,
            "h": 3_600.0,
        }[match.group(2)]
    )
    if duration <= 0:
        raise argparse.ArgumentTypeError("duration must be greater than zero")
    return duration


class DebugCmd:
    def add_arguments(self, subparser: argparse.ArgumentParser) -> None:
        subparser.add_argument(
            "--host",
            type=str,
            default=_get_debug_server_host(),
            help="Hostname where the debug server is running",
        )
        subparser.add_argument(
            "--port",
            type=int,
            default=_get_debug_server_port(),
            help="Port that the debug server is listening on",
        )

    def run(self, args: argparse.Namespace) -> None:
        debug(args.host, args.port)


class TuiCmd:
    """Launch the mesh admin TUI through the Rust extension."""

    def add_arguments(self, subparser: argparse.ArgumentParser) -> None:
        subparser.set_defaults(_tui_subparser=subparser)
        subparser.add_argument(
            "--addr",
            "-a",
            required=True,
            help="Admin server address or MAST handle",
        )
        subparser.add_argument(
            "--admin-port",
            type=int,
            default=None,
            help="Admin port override for a MAST handle",
        )
        subparser.add_argument(
            "--refresh-ms",
            type=int,
            default=2000,
            help="Refresh interval in milliseconds (default: 2000)",
        )
        subparser.add_argument(
            "--theme",
            choices=("nord", "doom-nord-light"),
            default="nord",
            help="Color theme (default: nord)",
        )
        subparser.add_argument(
            "--lang",
            choices=("en", "zh"),
            default="en",
            help="Display language (default: en)",
        )
        self._add_tls_arguments(subparser)

    @staticmethod
    def _add_tls_arguments(subparser: argparse.ArgumentParser) -> None:
        subparser.add_argument(
            "--tls-ca",
            default=None,
            help="Path to a PEM CA certificate for TLS server verification",
        )
        subparser.add_argument(
            "--tls-cert",
            default=None,
            help="Path to a PEM client certificate for mutual TLS",
        )
        subparser.add_argument(
            "--tls-key",
            default=None,
            help="Path to a PEM client private key for mutual TLS",
        )
        subparser.add_argument(
            "--plaintext",
            action="store_true",
            help="Disable TLS and use plain HTTP",
        )

    def run(self, args: argparse.Namespace) -> None:
        tls_paths = (args.tls_ca, args.tls_cert, args.tls_key)
        if args.plaintext and any(path is not None for path in tls_paths):
            args._tui_subparser.error(
                "--plaintext cannot be used with --tls-ca, --tls-cert, or --tls-key"
            )
        run_mesh_admin_tui(
            args.addr,
            admin_port=args.admin_port,
            refresh_ms=args.refresh_ms,
            theme=args.theme,
            lang=args.lang,
            tls_ca=args.tls_ca,
            tls_cert=args.tls_cert,
            tls_key=args.tls_key,
            plaintext=args.plaintext,
        )


# ── New commands ──────────────────────────────────────────────────────────


class ApplyCmd:
    def add_arguments(self, subparser: argparse.ArgumentParser) -> None:
        subparser.add_argument(
            "module_path",
            nargs="?",
            default=None,
            type=str,
            help="Job object (myjob.job). Defaults to the context's saved spec.",
        )

    def run(self, args: argparse.Namespace) -> None:
        apply_job(args.module_path)


class ExecCmd:
    def add_arguments(self, subparser: argparse.ArgumentParser) -> None:
        # ── Targeting (mutually exclusive; default is --one) ──────────────
        target = subparser.add_mutually_exclusive_group()
        target.add_argument(
            "--all",
            action="store_true",
            default=False,
            dest="run_all",
            help="All ranks on all meshes. Writes per-rank files.",
        )
        target.add_argument(
            "--mesh",
            type=str,
            default=None,
            metavar="NAME",
            help="All ranks on NAME. Writes per-rank files.",
        )
        target.add_argument(
            "--one",
            action="store_true",
            default=False,
            help="Stream output from rank 0 of the first mesh (default).",
        )
        target.add_argument(
            "--point",
            type=str,
            default=None,
            metavar="DIM=N,DIM=N",
            help="Stream output from one rank, e.g. --point host=4,gpu=3.",
        )

        subparser.add_argument(
            "--per-host",
            type=str,
            default=None,
            metavar="DIM=N",
            dest="per_host",
            help="Spawn N processes per host (e.g. gpu=4). Sets MONARCH_RANK_<DIM> "
            "and MONARCH_SIZE_<DIM> for each dimension.",
        )
        subparser.add_argument(
            "-e",
            "--env",
            action="append",
            default=[],
            help="Extra environment variables as KEY=VALUE (can be repeated)",
        )
        subparser.add_argument(
            "--workdir",
            type=str,
            default=None,
            help="Working directory on workers",
        )
        subparser.add_argument(
            "--python-executable",
            type=str,
            default=None,
            metavar="PATH",
            help="Override worker Python (requires Monarch). Pass FILE.py or "
            "-m MODULE to run inside the worker process.",
        )
        subparser.add_argument(
            "--kill",
            action="store_true",
            default=False,
            help="Kill the job after the command finishes",
        )
        subparser.add_argument(
            "--script",
            type=str,
            default=None,
            help="Read a bash script from FILE (use '-' for stdin)",
        )
        subparser.add_argument(
            "-m",
            dest="module",
            default=None,
            metavar="MODULE",
            help="Run a Python module as a script (like python -m)",
        )
        subparser.add_argument(
            "cmd",
            nargs=argparse.REMAINDER,
            help="Command to run on workers",
        )

    def run(self, args: argparse.Namespace) -> None:
        cmd = args.cmd
        if cmd and cmd[0] == "--":
            cmd = cmd[1:]
        if args.module:
            cmd = ["-m", args.module] + cmd
        if not cmd and args.script is None:
            print(
                "Error: no command specified (use cmd args or --script)",
                file=sys.stderr,
            )
            sys.exit(1)

        per_host: dict[str, int] | None = None
        if args.per_host:
            k, v = args.per_host.split("=", 1)
            per_host = {k.strip(): int(v.strip())}
        rc = exec_on_job(
            cmd,
            run_all=args.run_all,
            mesh_name=args.mesh,
            point_str=args.point,
            env=args.env or None,
            workdir=args.workdir,
            kill=args.kill,
            script=args.script,
            per_host=per_host,
            python_executable=args.python_executable,
        )
        if rc != 0:
            sys.exit(rc)


class ShellCmd:
    def add_arguments(self, subparser: argparse.ArgumentParser) -> None:
        subparser.add_argument(
            "--mesh",
            type=str,
            default=None,
            metavar="NAME",
            help="Open the shell on the named mesh (default: first mesh)",
        )
        subparser.add_argument(
            "--point",
            type=str,
            default=None,
            metavar="DIM=N,DIM=N",
            help="Open the shell at a coordinate (default: flat rank 0)",
        )
        subparser.add_argument(
            "-e",
            "--env",
            action="append",
            default=[],
            help="Extra environment variables as KEY=VALUE (can be repeated)",
        )
        subparser.add_argument(
            "--workdir",
            type=str,
            default=None,
            help="Working directory on the worker",
        )
        subparser.add_argument(
            "--kill",
            action="store_true",
            default=False,
            help="Kill the job after the shell exits",
        )

    def run(self, args: argparse.Namespace) -> None:
        rc = shell_on_job(
            mesh_name=args.mesh,
            point_str=args.point,
            env=args.env or None,
            workdir=args.workdir,
            kill=args.kill,
        )
        if rc != 0:
            sys.exit(rc)


class ContextCmd:
    def add_arguments(self, subparser: argparse.ArgumentParser) -> None:
        sub = subparser.add_subparsers(title="CONTEXT COMMANDS", dest="context_cmd")

        # create
        p_create = sub.add_parser("create", help="Create a new context")
        p_create.add_argument("name", type=str, help="Context name")
        p_create.set_defaults(context_func=lambda a: context_create(a.name))

        # use
        p_use = sub.add_parser("use", help="Switch .monarch/job_state.pkl to a context")
        p_use.add_argument("name", type=str, help="Context name to activate")
        p_use.set_defaults(context_func=lambda a: context_use(a.name))

        # rm
        p_rm = sub.add_parser("rm", help="Remove a context (kills the job)")
        p_rm.add_argument("name", type=str, help="Context name to remove")
        p_rm.set_defaults(context_func=lambda a: context_rm(a.name))

        # ls
        p_ls = sub.add_parser("ls", help="List contexts")
        p_ls.set_defaults(context_func=lambda a: context_ls())

    def run(self, args: argparse.Namespace) -> None:
        if not hasattr(args, "context_func"):
            # No subcommand given — print help
            args._subparser.print_help()
            sys.exit(1)
        args.context_func(args)


class KillCmd:
    def add_arguments(self, subparser: argparse.ArgumentParser) -> None:
        subparser.add_argument(
            "name",
            nargs="?",
            default=None,
            help="Context name to kill (default: active context)",
        )

    def run(self, args: argparse.Namespace) -> None:
        from monarch._src.job.job import job_load
        from monarch._src.tools.commands import (
            _context_state,
            _current_context,
            DEFAULT_JOB_PATH,
        )

        name = args.name or _current_context()
        if name is not None:
            state_file = _context_state(name)
            if state_file.exists():
                job_load(str(state_file)).kill()
                state_file.unlink(missing_ok=True)
                print(f"Killed context '{name}'")
                return
        job_path = Path(DEFAULT_JOB_PATH)
        job_load(str(job_path)).kill()
        job_path.unlink(missing_ok=True)
        print("Killed job")


class ProfileCmd:
    def add_arguments(self, subparser: argparse.ArgumentParser) -> None:
        subparser.add_argument(
            "source",
            nargs="?",
            default=None,
            help=(
                "Mesh-admin URL, or 'mast' to discover it from a MAST job "
                "(default: active job)"
            ),
        )
        subparser.add_argument(
            "mast_job",
            nargs="?",
            default=None,
            help="MAST job ID when SOURCE is 'mast'",
        )
        subparser.add_argument(
            "--time",
            default="10s",
            dest="duration",
            type=_parse_duration,
            help="Time to collect traces (default: 10s)",
        )
        subparser.add_argument(
            "-o",
            "--output",
            type=Path,
            default=None,
            help="Output path (default: /tmp/$USER/monarch_profiles/)",
        )
        subparser.add_argument(
            "--role-name",
            type=str,
            default=None,
            help="MAST role that hosts mesh-admin (default: auto-detect)",
        )
        subparser.add_argument(
            "--dashboard-port",
            type=int,
            default=_DEFAULT_DASHBOARD_PORT,
            help="Mesh-admin dashboard port for a MAST target",
        )

    def run(self, args: argparse.Namespace) -> None:
        if args.source == "mast":
            if args.mast_job is None:
                raise RuntimeError("a MAST job ID is required after 'mast'")
            try:
                from monarch.monarch_dashboard.meta.mast import (
                    open_mast_dashboard_forward,
                )
            except ImportError as error:
                raise RuntimeError(
                    "MAST profile discovery is only available in Meta-internal builds"
                ) from error

            with open_mast_dashboard_forward(
                job_name=args.mast_job,
                role_name=args.role_name,
                dashboard_port=args.dashboard_port,
            ) as local_url:
                self._collect_and_export(local_url, args)
            return

        telemetry_url = self._resolve_telemetry_url(args)
        self._collect_and_export(telemetry_url, args)

    def _collect_and_export(self, telemetry_url: str, args: argparse.Namespace) -> None:
        output = str(args.output) if args.output is not None else None
        sys.stderr.write(f"Collecting traces for {args.duration:g}s...\n")
        start_us = time.time_ns() // 1_000
        time.sleep(args.duration)
        end_us = time.time_ns() // 1_000
        result = export_profile(
            telemetry_url,
            start_us,
            end_us,
            output,
            upload=True,
        )
        sys.stdout.write(f"{result}\n")

    def _resolve_telemetry_url(self, args: argparse.Namespace) -> str:
        if args.mast_job is not None:
            raise RuntimeError("pass one mesh-admin URL or 'mast MAST_JOB_ID'")

        if args.source is not None:
            return args.source

        job = load_current_job()
        telemetry_url = job.state().telemetry_url
        if telemetry_url is None:
            raise RuntimeError("distributed telemetry is not enabled for this job")
        return telemetry_url


def _format_query_table(result: dict[str, Any]) -> str:
    rows_value = result.get("rows", [])
    if not isinstance(rows_value, list):
        raise RuntimeError(f"query returned invalid rows: {rows_value!r}")
    if not rows_value:
        return "(0 rows)"
    if not all(isinstance(row, dict) for row in rows_value):
        raise RuntimeError(f"query returned invalid rows: {rows_value!r}")

    rows: list[dict[str, Any]] = rows_value

    def row_count() -> str:
        noun = "row" if len(rows) == 1 else "rows"
        return f"({len(rows)} {noun})"

    columns: list[str] = []
    for row in rows:
        for column in row:
            if column not in columns:
                columns.append(column)
    if not columns:
        return row_count()

    def render(value: object) -> str:
        if value is None:
            return "NULL"
        if isinstance(value, (dict, list)):
            return json.dumps(value, separators=(",", ":"), sort_keys=True)
        return str(value)

    rendered = [[render(row.get(column)) for column in columns] for row in rows]
    widths = [
        max(len(column), *(len(row[index]) for row in rendered))
        for index, column in enumerate(columns)
    ]

    def line(values: list[str]) -> str:
        return " | ".join(
            value.ljust(widths[index]) for index, value in enumerate(values)
        )

    header = line(columns)
    separator = "-+-".join("-" * width for width in widths)
    body = [line(row) for row in rendered]
    return "\n".join([header, separator, *body, row_count()])


class QueryCmd:
    def add_arguments(self, subparser: argparse.ArgumentParser) -> None:
        subparser.add_argument(
            "sql",
            nargs="?",
            default=None,
            help="DataFusion SQL string, or '-' to read from stdin",
        )
        subparser.add_argument(
            "-f",
            "--file",
            dest="sql_file",
            type=Path,
            default=None,
            help="Read SQL from a file",
        )
        subparser.add_argument(
            "--format",
            dest="output_format",
            choices=("table", "json", "jsonl"),
            default="table",
            help="Output format (default: table)",
        )
        subparser.add_argument(
            "--timeout",
            type=_parse_duration,
            default=None,
            help=(
                "Query timeout, such as 30s or 2m "
                f"(default: {DEFAULT_QUERY_TIMEOUT_SEC:g}s)"
            ),
        )
        subparser.add_argument(
            "--dir",
            action="append",
            default=None,
            metavar="PATH",
            help=(
                "Query telemetry persisted under PATH ({persist_dir}/{apply_id}) "
                "instead of the active job; repeatable"
            ),
        )

    def _read_sql(self, args: argparse.Namespace) -> str:
        if args.sql is not None and args.sql_file is not None:
            raise RuntimeError("pass SQL or --file, not both")
        if args.sql_file is not None:
            sql = args.sql_file.read_text(encoding="utf-8")
        elif args.sql == "-":
            sql = sys.stdin.read()
        elif args.sql is not None:
            sql = args.sql
        elif not sys.stdin.isatty():
            sql = sys.stdin.read()
        else:
            raise RuntimeError("pass SQL, --file PATH, or pipe SQL on stdin")
        if not sql.strip():
            raise RuntimeError("SQL query is empty")
        return sql

    def run(self, args: argparse.Namespace) -> None:
        try:
            sql = self._read_sql(args)
        except (RuntimeError, OSError, UnicodeError) as error:
            raise SystemExit(f"monarch query: {error}") from None
        if args.dir is not None:
            result = self._query_persisted(args.dir, sql)
        else:
            result = self._query_job(args, sql)
        self._write(args, result)

    def _query_persisted(self, dirs: list[str], sql: str) -> dict[str, Any]:
        try:
            engine, instances = open_persisted_engine(dirs)
        except (RuntimeError, OSError) as error:
            raise SystemExit(f"monarch query: {error}") from None
        sys.stderr.write(format_instances(instances) + "\n")
        try:
            rows = engine.query(sql).to_pylist()
        except Exception as error:  # SQL errors from Rust are plain `Exception`.
            raise SystemExit(f"monarch query: {error}") from None
        return {"rows": rows}

    def _query_job(self, args: argparse.Namespace, sql: str) -> dict[str, Any]:
        try:
            job = job_load()
        except FileNotFoundError:
            raise SystemExit(
                "monarch query: no active job was found in this context; "
                "run 'monarch apply' first"
            ) from None
        try:
            client = job.telemetry_query_client()
            return (
                client.query(sql)
                if args.timeout is None
                else client.query(sql, timeout=args.timeout)
            )
        except TimeoutError:
            raise SystemExit(
                "monarch query: query timed out; try increasing --timeout"
            ) from None
        except (RuntimeError, OSError, json.JSONDecodeError, UnicodeError) as error:
            raise SystemExit(f"monarch query: {error}") from None

    def _write(self, args: argparse.Namespace, result: dict[str, Any]) -> None:
        try:
            if args.output_format == "json":
                output = json.dumps(result, indent=2, sort_keys=True, default=str)
            elif args.output_format == "jsonl":
                rows = result.get("rows", [])
                if not isinstance(rows, list):
                    raise RuntimeError(f"query returned invalid rows: {rows!r}")
                # Zero rows intentionally produce zero JSONL records.
                output = "\n".join(
                    json.dumps(row, sort_keys=True, default=str) for row in rows
                )
            else:
                output = _format_query_table(result)
        except RuntimeError as error:
            raise SystemExit(f"monarch query: {error}") from None
        if output:
            sys.stdout.write(output + "\n")


class DashboardCmd:
    def add_arguments(self, subparser: argparse.ArgumentParser) -> None:
        subparser.set_defaults(_dashboard_subparser=subparser)
        sub = subparser.add_subparsers(title="DASHBOARD COMMANDS", dest="dashboard_cmd")
        mast = sub.add_parser(
            "mast",
            help="Relay an existing MAST job's Monarch dashboard through this host",
        )
        mast.add_argument(
            "job",
            type=str,
            help="Direct MAST job name.",
        )
        mast.add_argument(
            "--role-name",
            type=str,
            default=None,
            help=(
                "MAST task group / Monarch host mesh role that hosts the dashboard. "
                "If omitted, Monarch probes every role and uses the single reachable dashboard."
            ),
        )
        mast.add_argument(
            "--dashboard-port",
            type=int,
            default=_DEFAULT_DASHBOARD_PORT,
            help="Dashboard port on the MAST task.",
        )
        mast.set_defaults(dashboard_func=self._run_mast)
        open_parser = sub.add_parser(
            "open",
            help="Serve the Monarch dashboard over persisted telemetry",
        )
        open_parser.add_argument(
            "dirs",
            nargs="+",
            metavar="PATH",
            help="Persisted telemetry directory ({persist_dir}/{apply_id}).",
        )
        open_parser.add_argument(
            "--port",
            type=int,
            default=_DEFAULT_DASHBOARD_PORT,
            help="Dashboard port.",
        )
        open_parser.set_defaults(dashboard_func=self._run_open)

    def run(self, args: argparse.Namespace) -> None:
        if not hasattr(args, "dashboard_func"):
            args._dashboard_subparser.print_help()
            sys.exit(1)
        args.dashboard_func(args)

    def _run_mast(self, args: argparse.Namespace) -> None:
        try:
            from monarch.monarch_dashboard.meta.mast import serve_mast_dashboard_relay
        except ImportError:
            sys.stderr.write(
                "Error: `monarch-launch dashboard mast` is only available in "
                "Meta-internal builds.\n"
            )
            sys.exit(1)

        serve_mast_dashboard_relay(
            job_name=args.job,
            role_name=args.role_name,
            dashboard_port=args.dashboard_port,
        )

    def _run_open(self, args: argparse.Namespace) -> None:
        try:
            engine, instances = open_persisted_engine(args.dirs)
            info = start_telemetry_servers(
                QueryEngineAdapter(engine), port=args.port, include_dashboard=True
            )
        except (RuntimeError, OSError) as error:
            raise SystemExit(f"monarch dashboard: {error}") from None
        sys.stderr.write(format_instances(instances) + "\n")
        sys.stderr.write(f"Monarch Dashboard: {info['url']} (Ctrl-C to stop)\n")
        try:
            info["handle"].join()
        except KeyboardInterrupt:
            pass


def get_parser() -> argparse.ArgumentParser:
    """Build the Monarch command-line parser."""
    parser = argparse.ArgumentParser(
        description="Run and inspect distributed jobs.",
        epilog=help_epilog(),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    subparser = parser.add_subparsers(title="commands", metavar="COMMAND")
    help_parser = subparser.add_parser(
        "help",
        help="Look up a command, guide, or Python API",
        epilog=parser.epilog,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    help_parser.add_argument(
        "topic", nargs="*", help="Command path, guide, or dotted Python name"
    )
    help_parser.set_defaults(_help_commands=subparser.choices)

    context_cmd = ContextCmd()
    context_parser = subparser.add_parser("context", help="Manage job contexts")
    context_cmd.add_arguments(context_parser)
    context_parser.set_defaults(func=context_cmd.run, _subparser=context_parser)

    for cmd_name, cmd, cmd_help in [
        ("apply", ApplyCmd(), "Provision workers from a job spec"),
        ("exec", ExecCmd(), "Run a command on workers"),
        ("shell", ShellCmd(), "Open a worker shell"),
        ("kill", KillCmd(), "Kill the active job"),
        ("query", QueryCmd(), "Query telemetry with SQL"),
        ("profile", ProfileCmd(), "Capture a Perfetto trace"),
        ("tui", TuiCmd(), "Inspect a mesh in the terminal"),
        ("debug", DebugCmd(), "Connect to the debug server"),
        ("dashboard", DashboardCmd(), "Serve Monarch dashboards"),
    ]:
        cmd_parser = subparser.add_parser(cmd_name, help=cmd_help, description=cmd_help)
        cmd.add_arguments(cmd_parser)
        cmd_parser.set_defaults(func=cmd.run)
    return parser


def main(argv: list[str] = sys.argv[1:]) -> None:
    """Dispatch a CLI command or print offline help."""
    parser = get_parser()
    args = parser.parse_args(argv)
    if hasattr(args, "_help_commands"):
        show_help(parser, args._help_commands, args.topic)
        parser.exit()
    if not hasattr(args, "func"):
        parser.print_help()
        sys.exit(1)

    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.insert(0, cwd)
    try:
        args.func(args)
    finally:
        shutdown_context().get()


if __name__ == "__main__":
    main()
