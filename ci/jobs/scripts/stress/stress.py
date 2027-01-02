#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""This script is used in docker images for stress tests and upgrade tests"""
import argparse
import json
import logging
import os
import queue
import random
import re
import shlex
import shutil
import signal
import subprocess
import time
import threading
from multiprocessing import cpu_count
from pathlib import Path
from subprocess import PIPE, STDOUT, Popen, call, check_output
from typing import Dict, List, Optional, Tuple

# Failpoint that delays every background mutation by a bounded random amount.
MUTATION_DELAY_FAILPOINT = "mutate_task_random_sleep_in_prepare"

# Databases the hung check keeps attached. The log export sends the system logs
# of the run from the `Distributed` tables of `ci_logs_export` (the default of
# `LOG_EXPORT_DATABASE` in `ci/jobs/scripts/functional_tests/setup_log_cluster.sh`),
# and they are created with `flush_on_detach=0`, so detaching that database
# drops whatever is still queued and exports nothing for the rest of the run.
KEEP_DATABASES = ("system", "ci_logs_export")

# GNU `tar` exit statuses: 0 - success, 1 - some files differ (a file changed
# or shrank while it was being read), 2 and above - a fatal error.
TAR_EXIT_DIFFERS = 1


class ServerDied(Exception):
    pass


def escape_tsv_info(text: str) -> str:
    # Escape CR alongside the other separators rather than dropping it.
    # Bare CR is emitted by tools like `apt-get`/`dpkg` to overwrite
    # progress frames in place, and the hung-check path embeds dpkg
    # output verbatim when `clickhouse-test --capture-client-stacktrace`
    # installs `lldb` on the fly. Left raw in the TSV, those CRs are
    # turned back into LF by universal-newlines mode at read time and
    # fragment the row. Encoding them as `\r` keeps the diagnostic
    # detail intact for the unescape pass in `read_test_results`.
    # The backslash must be escaped first, otherwise an on-disk `\n` is
    # ambiguous between an encoded LF and the payload's own two characters.
    return (
        text.replace("\\", "\\\\")
        .replace("\0", "\\0")
        .replace("\t", "\\t")
        .replace("\r", "\\r")
        .replace("\n", "\\n")
    )


HUNG_CHECK_INFO_BUDGET = 32 * 1024


def build_hung_check_info(hung_check_log: Path) -> str:
    """Build the `info` cell of the `Hung check failed` row from `hung_check.log`.

    Bounded, and read from the head: `clickhouse-test --hung-check` prints the
    verdict and the longest-running queries first, so the head is the diagnostic
    region. The whole log is uploaded as a CI artifact.
    """
    with open(hung_check_log, "rb") as f:
        # The extra byte separates "exactly the budget" from "there was more".
        chunk = f.read(HUNG_CHECK_INFO_BUDGET + 1)
    log_text = chunk[:HUNG_CHECK_INFO_BUDGET].decode("utf-8", errors="replace")
    if len(chunk) > HUNG_CHECK_INFO_BUDGET:
        # Keep the trailing fragment: one hung query is one unescaped line of
        # arbitrary length, so dropping a partial last line can erase the whole
        # processlist.
        log_text = (
            "(truncated; see the hung_check.log artifact for the full output;"
            " showing the first 32 KiB, whose last line may be cut)\n"
            + log_text
            + "\n..."
        )
    return log_text


def quote_identifier(name: str) -> str:
    """`name` as a back-quoted ClickHouse identifier, escaped as `readBackQuotedString` expects."""
    return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`"


class RandomDisruptor:
    """Background thread that randomly kills queries, client processes, mutations and transactions,
    briefly stops background operations such as merges, empties caches and restarts
    replicas, during stress tests.

    This helps test that queries and mutations are cancelled correctly, handles
    scenarios where the client unexpectedly disconnects (issue #39803), and exercises
    operations that run while one of the background activities in `_SYSTEM_STATEMENT_PAIRS`
    is unavailable, or while the data they cache disappears.
    """

    # Subprocess caps for one loop iteration: a SELECT to pick a victim, then the kill.
    _SELECT_TIMEOUT = 5
    _KILL_QUERY_TIMEOUT = 5
    _KILL_MUTATION_TIMEOUT = 15
    # A `SYSTEM STOP/START ...` without a table walks every database and table, so it needs a
    # longer cap than the kills above. Deliberately less generous than the same statements get
    # in `prepare_for_hung_check` (30s and five retries): here a slow one is worth giving up
    # on, since the next iteration comes around anyway and that teardown is the backstop.
    _SYSTEM_STATEMENT_TIMEOUT = 15
    _SYSTEM_STATEMENT_PAUSE_MIN = 1.0
    _SYSTEM_STATEMENT_PAUSE_MAX = 10.0
    # Retries for the restart only: a failed stop is harmless (the pause just does not
    # happen), but a start that never lands leaves the operation stopped until
    # `prepare_for_hung_check` runs at the very end of the run. Skipped once shutdown is
    # requested, since that teardown is about to retry the same statement anyway.
    _SYSTEM_STATEMENT_RESTART_ATTEMPTS = 3
    _SYSTEM_STATEMENT_RESTART_BACKOFF = 2.0
    # (stop, start) pairs the pause branch picks from uniformly. Only add a pair whose start
    # fully undoes its stop and that `prepare_for_hung_check` also restarts, since that
    # teardown is the last-resort net for a start this thread never managed to run.
    _SYSTEM_STATEMENT_PAIRS = (
        ("STOP MERGES", "START MERGES"),
        ("STOP TTL MERGES", "START TTL MERGES"),
        ("STOP MOVES", "START MOVES"),
        ("STOP VIEWS", "START VIEWS"),
        ("PAUSE VIEWS", "START VIEWS"),
        ("STOP FETCHES", "START FETCHES"),
        ("STOP DISTRIBUTED SENDS", "START DISTRIBUTED SENDS"),
        ("STOP REPLICATED SENDS", "START REPLICATED SENDS"),
        ("STOP REPLICATION QUEUES", "START REPLICATION QUEUES"),
        ("STOP CLEANUP", "START CLEANUP"),
        ("STOP PULLING REPLICATION LOG", "START PULLING REPLICATION LOG"),
    )
    # Server-wide statements the one-shot branch runs: a lost Keeper session, objects that the
    # running queries use going away and loading again, and memory returned to the system.
    _ONE_SHOT_STATEMENTS = (
        "RECONNECT ZOOKEEPER",
        "FLUSH ASYNC INSERT QUEUE",
        "UNLOAD DICTIONARIES",
        "RELOAD FUNCTIONS",
        "RELOAD USERS",
        "JEMALLOC PURGE",
        # Every refreshable materialized view at once, and the background activity of streaming tables.
        "REFRESH ALL BACKGROUND",
    )
    # Statements that throw `SUPPORT_IS_DISABLED` in some builds: sanitizer builds have no jemalloc.
    _OPTIONAL_STATEMENTS = ("JEMALLOC PURGE",)
    # Caches the cache branch empties, one per iteration, while queries are reading through them.
    _CACHES = (
        "MARK CACHE",
        "UNCOMPRESSED CACHE",
        "INDEX MARK CACHE",
        "INDEX UNCOMPRESSED CACHE",
        "PRIMARY INDEX CACHE",
        "COLUMNS CACHE",
        "MMAP CACHE",
        "PAGE CACHE",
        "QUERY CACHE",
        "QUERY CONDITION CACHE",
        "COMPILED EXPRESSION CACHE",
        "FILESYSTEM CACHE",
        "SCHEMA CACHE",
        "STATISTICS CACHE",
        "VECTOR SIMILARITY INDEX CACHE",
        "TEXT INDEX CACHES",
        "ICEBERG METADATA CACHE",
        "PAIMON METADATA CACHE",
        "PARQUET METADATA CACHE",
        "VORTEX METADATA CACHE",
        "AI CALL RESULT CACHE",
        "ENCRYPTION HEADERS CACHE",
        "POINT IN POLYGON CACHE",
        "FORMAT SCHEMA CACHE",
        "AVRO SCHEMA CACHE",
        "S3 CLIENT CACHE",
        "TIME SERIES CACHES",
        "DISK METADATA CACHE",
        "DNS CACHE",
        "CONNECTIONS CACHE",
    )
    # Longest an iteration can run, plus margin, so stop() outlasts one of them. The pause
    # branch is the stop, the wait and the start back to back; on shutdown the wait collapses,
    # but bound it for the case where stop() arrives just before the pause begins.
    _JOIN_TIMEOUT = (
        max(
            _SELECT_TIMEOUT + _KILL_MUTATION_TIMEOUT,
            _SYSTEM_STATEMENT_TIMEOUT
            + _SYSTEM_STATEMENT_PAUSE_MAX
            + _SYSTEM_STATEMENT_RESTART_ATTEMPTS * _SYSTEM_STATEMENT_TIMEOUT
            + (_SYSTEM_STATEMENT_RESTART_ATTEMPTS - 1) * _SYSTEM_STATEMENT_RESTART_BACKOFF,
        )
        + 5
    )

    def __init__(self, interval: float = 3.0):
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._interval = interval

    def _kill_random_query(self) -> None:
        """Select a random query from system.processes and kill it."""
        try:
            # Get a random query_id, excluding our own queries and system queries
            result = check_output(
                "clickhouse client --receive_timeout=5 -q \""
                "SELECT query_id FROM system.processes "
                "WHERE query NOT LIKE '%system.processes%' "
                "AND query NOT LIKE '%KILL QUERY%' "
                "AND elapsed > 0.1 "
                "ORDER BY rand() LIMIT 1\" 2>/dev/null",
                shell=True,
                timeout=self._SELECT_TIMEOUT,
            )
            # Strip only the row delimiter: a query_id may legitimately start or end with
            # a space, and TSV escapes the separators, so a raw newline is always the
            # delimiter rather than part of the value.
            query_id = result.decode("utf-8").removesuffix("\n")
            if query_id:
                # Shutdown may have been requested while the SELECT above was running.
                if self._stop_event.is_set():
                    return
                logging.info("Killing random query: %s", query_id)
                # A query_id is arbitrary text (tests pass --query_id), so pass it as a query
                # parameter instead of interpolating it: parameters are read with
                # deserializeTextEscaped, the exact inverse of the TSV escaping above.
                returncode = call(
                    [
                        "clickhouse",
                        "client",
                        "--receive_timeout=5",
                        "--param_query_id",
                        query_id,
                        "-q",
                        "KILL QUERY WHERE query_id = {query_id:String} ASYNC",
                    ],
                    stderr=subprocess.DEVNULL,
                    timeout=self._KILL_QUERY_TIMEOUT,
                )
                # Both expected outcomes exit 0: a matched kill prints a kill_status row,
                # a query that already finished prints nothing. Non-zero means the command
                # itself is broken, which would silently disable the disruptor.
                if returncode:
                    logging.warning(
                        "KILL QUERY exited %s for query_id %s", returncode, query_id
                    )
        except subprocess.TimeoutExpired as e:
            # Expected while the server is loaded, and far too frequent to report louder.
            logging.debug("Random query kill timed out: %s", e)
        except Exception as e:
            # Anything else means the disruptor itself is misbehaving.
            logging.warning("Random query kill failed: %s: %s", type(e).__name__, e)

    def _kill_random_client(self) -> None:
        """Kill a random client process."""
        try:
            # Get list of clickhouse-test child processes: clickhouse client, and `protocol_client.py`,
            # which runs the tests over the other protocols (see `--protocols`), so that the server
            # sees the client of every protocol disconnect in the middle of a query.
            result = check_output(
                "pgrep -f 'clickhouse-client|clickhouse client|protocol_client[.]py' 2>/dev/null || true",
                shell=True,
                timeout=5,
            )
            pids = [p.strip() for p in result.decode("utf-8").strip().split("\n") if p.strip()]
            if pids:
                # Pick a random pid and kill it
                pid = random.choice(pids)
                logging.info("Killing random client process: %s", pid)
                try:
                    os.kill(int(pid), signal.SIGTERM)
                except (ProcessLookupError, ValueError):
                    pass  # Process already gone
        except subprocess.TimeoutExpired as e:
            logging.debug("Random client kill timed out: %s", e)
        except Exception as e:
            logging.warning("Random client kill failed: %s: %s", type(e).__name__, e)

    def _kill_random_mutation(self) -> None:
        """Select a random unfinished mutation and kill it."""
        try:
            # Skip mutations already killed: KILL MUTATION is not instantaneous, a mutation
            # stays visible with is_killed=1 and is_done=0 while it finalizes.
            result = check_output(
                "clickhouse client --receive_timeout=5 -q \""
                "SELECT mutation_id, database, table "
                "FROM system.mutations "
                "WHERE NOT is_done AND NOT is_killed "
                "ORDER BY rand() LIMIT 1\" 2>/dev/null",
                shell=True,
                timeout=self._SELECT_TIMEOUT,
            )
            # Strip only the row delimiter, so a name that starts or ends with a space
            # survives; TSV escapes the separators, so a raw newline is the delimiter.
            line = result.decode("utf-8").removesuffix("\n")
            if line:
                mutation_id, db, table = line.split("\t")
                # Shutdown may have been requested while the SELECT above was running.
                if self._stop_event.is_set():
                    return
                logging.info("Killing random mutation: %s on %s.%s", mutation_id, db, table)
                # Names are arbitrary text, so pass them as query parameters instead of
                # interpolating: parameters are read with deserializeTextEscaped, the exact
                # inverse of the TSV escaping above.
                # KILL MUTATION is ASYNC by default (ASTKillQueryQuery::sync = false), so it
                # returns a kill_status row without waiting for the mutation to finalize. The
                # subprocess cap stays above --receive_timeout so the client's own timeout is
                # the one that governs.
                returncode = call(
                    [
                        "clickhouse",
                        "client",
                        "--receive_timeout=10",
                        "--param_database",
                        db,
                        "--param_table",
                        table,
                        "--param_mutation_id",
                        mutation_id,
                        "-q",
                        "KILL MUTATION WHERE database = {database:String} "
                        "AND table = {table:String} AND mutation_id = {mutation_id:String}",
                    ],
                    stderr=subprocess.DEVNULL,
                    timeout=self._KILL_MUTATION_TIMEOUT,
                )
                # A mutation that finished or a table dropped meanwhile still exits 0, so a
                # non-zero code means the command itself is broken.
                if returncode:
                    logging.warning(
                        "KILL MUTATION exited %s for %s on %s.%s",
                        returncode,
                        mutation_id,
                        db,
                        table,
                    )
        except subprocess.TimeoutExpired as e:
            logging.debug("Random mutation kill timed out: %s", e)
        except Exception as e:
            logging.warning("Random mutation kill failed: %s: %s", type(e).__name__, e)

    def _kill_random_transaction(self) -> None:
        """Roll back a random running transaction, which a test opened with `BEGIN TRANSACTION`."""
        # Quiet: `system.transactions` exists only with `allow_experimental_transactions`.
        succeeded, output = self._run_query(
            "SELECT tid_hash FROM system.transactions WHERE state = 'RUNNING' ORDER BY rand() LIMIT 1",
            quiet=True,
            timeout=self._SELECT_TIMEOUT,
        )
        tid_hash = output.strip()
        if not succeeded or not tid_hash or self._stop_event.is_set():
            return
        if self._run_query("KILL TRANSACTION WHERE tid_hash = {tid_hash:UInt64}", {"tid_hash": tid_hash})[0]:
            logging.info("KILL TRANSACTION of tid_hash %s", tid_hash)

    def _run_query(
        self,
        query: str,
        params: Optional[Dict[str, str]] = None,
        quiet: bool = False,
        timeout: Optional[float] = None,
    ) -> Tuple[bool, str]:
        """Run `query`, returning whether it succeeded and its output. `quiet` logs a failure at
        debug level, for a query that a concurrent test routinely makes fail, for example by
        dropping its table."""
        timeout = self._SYSTEM_STATEMENT_TIMEOUT if timeout is None else timeout
        # Keep the subprocess cap above --receive_timeout so the client's own timeout is the one
        # that governs, as in the mutation kill above.
        # No AST fuzzing: the stress profile enables it, and a fuzzed `STOP` run after a successful `START` would undo it.
        command = ["clickhouse", "client", f"--receive_timeout={max(timeout - 5, 5)}", "--ast_fuzzer_runs=0"]
        # Values are passed as query parameters instead of interpolating them, as in the kills above.
        for name, value in (params or {}).items():
            command += [f"--param_{name}", value]
        command += ["-q", query]
        try:
            result = subprocess.run(command, capture_output=True, timeout=timeout, check=False)
        except subprocess.TimeoutExpired as e:
            logging.debug("%s timed out: %s", query, e)
            return False, ""
        except Exception as e:
            logging.warning("%s failed: %s: %s", query, type(e).__name__, e)
            return False, ""
        if result.returncode:
            # The first line of the client's error names the exception.
            error = result.stderr.decode("utf-8", errors="replace").strip().split("\n", 1)[0]
            logging.log(
                logging.DEBUG if quiet else logging.WARNING,
                "%s exited %s: %s",
                query,
                result.returncode,
                error,
            )
            return False, ""
        return True, result.stdout.decode("utf-8")

    def _select_rows(self, query: str, params: Optional[Dict[str, str]] = None) -> List[Dict]:
        """The rows of a `SELECT`, empty if it did not succeed."""
        succeeded, output = self._run_query(
            f"{query} FORMAT JSONEachRow", params, timeout=self._SELECT_TIMEOUT
        )
        if not succeeded:
            return []
        return [json.loads(line) for line in output.splitlines() if line]

    @staticmethod
    def _keep_databases_param() -> str:
        """`KEEP_DATABASES` as an `Array(String)` parameter."""
        return "[" + ",".join("'" + name.replace("\\", "\\\\").replace("'", "\\'") + "'" for name in KEEP_DATABASES) + "]"

    def _run_system_statement(self, statement: str) -> bool:
        """Run `SYSTEM <statement>`, reporting whether it succeeded."""
        return self._run_query(f"SYSTEM {statement}", quiet=statement in self._OPTIONAL_STATEMENTS)[0]

    def _pause_random_operation(self) -> None:
        """Stop a background operation server-wide for a short interval, then start it again."""
        stop_statement, start_statement = random.choice(self._SYSTEM_STATEMENT_PAIRS)
        pause = random.uniform(self._SYSTEM_STATEMENT_PAUSE_MIN, self._SYSTEM_STATEMENT_PAUSE_MAX)
        try:
            if self._run_system_statement(stop_statement):
                logging.info("SYSTEM %s, resuming in %.1fs", stop_statement, pause)
                # Interruptible, so a shutdown request cuts the pause short instead of
                # holding stop() for the full interval.
                self._stop_event.wait(pause)
        finally:
            # Always run the start: on shutdown, and also when the stop above reported a
            # failure, since a client-side timeout does not mean the server skipped the
            # statement. Retried, so one failed attempt does not leave the operation
            # stopped until `prepare_for_hung_check`'s own retry at the very end of the run.
            for attempt in range(1, self._SYSTEM_STATEMENT_RESTART_ATTEMPTS + 1):
                if self._run_system_statement(start_statement):
                    if attempt > 1:
                        logging.info("SYSTEM %s succeeded on attempt %d", start_statement, attempt)
                    break
                attempts_left = self._SYSTEM_STATEMENT_RESTART_ATTEMPTS - attempt
                if not attempts_left or self._stop_event.is_set():
                    logging.error(
                        "Failed to run SYSTEM %s after %d attempt%s%s",
                        start_statement,
                        attempt,
                        "" if attempt == 1 else "s",
                        "" if attempts_left == 0 else " (shutting down, deferring to prepare_for_hung_check)",
                    )
                    break
                # Interruptible, so shutdown does not wait out the full backoff.
                self._stop_event.wait(self._SYSTEM_STATEMENT_RESTART_BACKOFF)

    def _drop_random_cache(self) -> None:
        """Empty one of the caches server-wide."""
        cache = random.choice(self._CACHES)
        if cache == "TIME SERIES CACHES":
            self._drop_random_time_series_caches()
            return
        if cache == "DISK METADATA CACHE":
            self._drop_random_disk_metadata_cache()
            return
        if self._run_system_statement(f"DROP {cache}"):
            logging.info("SYSTEM DROP %s", cache)

    def _drop_random_time_series_caches(self) -> None:
        """Empty the caches of a random `TimeSeries` table, the statement requires a table."""
        rows = self._select_rows(
            "SELECT database, name FROM system.tables "
            "WHERE engine = 'TimeSeries' ORDER BY rand() LIMIT 1"
        )
        if not rows or self._stop_event.is_set():
            return
        name = f"{quote_identifier(rows[0]['database'])}.{quote_identifier(rows[0]['name'])}"
        # Quiet: a test may drop the table at any moment.
        if self._run_query(f"SYSTEM DROP TIME SERIES CACHES {name}", quiet=True)[0]:
            logging.info("SYSTEM DROP TIME SERIES CACHES %s", name)

    def _drop_random_disk_metadata_cache(self) -> None:
        """Reload the metadata of a random object storage disk, the statement requires a disk."""
        rows = self._select_rows(
            "SELECT name FROM system.disks WHERE metadata_type != 'None' ORDER BY rand() LIMIT 1"
        )
        if not rows or self._stop_event.is_set():
            return
        name = quote_identifier(rows[0]["name"])
        # Quiet: a disk that a test created may have lost its storage by now.
        if self._run_query(f"SYSTEM DROP DISK METADATA CACHE {name}", quiet=True)[0]:
            logging.info("SYSTEM DROP DISK METADATA CACHE %s", name)

    def _run_one_shot_statement(self) -> None:
        """Run one of `_ONE_SHOT_STATEMENTS`."""
        statement = random.choice(self._ONE_SHOT_STATEMENTS)
        if self._run_system_statement(statement):
            logging.info("SYSTEM %s", statement)

    def _refresh_or_cancel_random_view(self) -> None:
        """Start a refresh of a random refreshable materialized view now, or cancel the running one."""
        rows = self._select_rows(
            "SELECT database, view FROM system.view_refreshes "
            "WHERE database NOT IN {keep:Array(String)} ORDER BY rand() LIMIT 1",
            {"keep": self._keep_databases_param()},
        )
        if not rows or self._stop_event.is_set():
            return
        name = f"{quote_identifier(rows[0]['database'])}.{quote_identifier(rows[0]['view'])}"
        statement = f"{random.choice(('REFRESH', 'CANCEL'))} VIEW {name}"
        # Quiet: a test may drop the view at any moment.
        if self._run_query(f"SYSTEM {statement}", quiet=True)[0]:
            logging.info("SYSTEM %s", statement)

    def _reload_random_dictionary(self) -> None:
        """Reload a random dictionary while queries read from it."""
        rows = self._select_rows(
            "SELECT database, name FROM system.dictionaries "
            "WHERE database NOT IN {keep:Array(String)} ORDER BY rand() LIMIT 1",
            {"keep": self._keep_databases_param()},
        )
        if not rows or self._stop_event.is_set():
            return
        # A dictionary from the server configuration has no database.
        name = quote_identifier(rows[0]["name"])
        if rows[0]["database"]:
            name = f"{quote_identifier(rows[0]['database'])}.{name}"
        # Quiet: the source of a test's dictionary may be gone, or fail on purpose.
        if self._run_query(f"SYSTEM RELOAD DICTIONARY {name}", quiet=True)[0]:
            logging.info("SYSTEM RELOAD DICTIONARY %s", name)

    def _restart_random_replica(self) -> None:
        """Reinitialize the Keeper session and the state of a random replicated table, or of all of them."""
        rows = self._select_rows(
            "SELECT database, table FROM system.replicas "
            "WHERE database NOT IN {keep:Array(String)} ORDER BY rand()",
            {"keep": self._keep_databases_param()},
        )
        if not rows or self._stop_event.is_set():
            return
        names = [f"{quote_identifier(row['database'])}.{quote_identifier(row['table'])}" for row in rows]
        if random.random() < 0.26:
            statement = "RESTART REPLICAS"
        else:
            statement, names = f"RESTART REPLICA {names[0]}", names[:1]
        if self._run_query(f"SYSTEM {statement}", quiet=True)[0]:
            logging.info("SYSTEM %s", statement)
            return
        # A restart that fails after detaching the table leaves it detached (`doRestartReplica`), also when
        # killed. `ATTACH` waits for the restart to end, as both take the table's DDL guard, and fails if it is back.
        for name in names:
            # On shutdown leave the rest: the teardown must not overlap these queries.
            if self._stop_event.is_set():
                logging.warning("Shutting down, not attaching back the tables of a failed SYSTEM %s", statement)
                break
            if self._run_query(f"ATTACH TABLE {name}", quiet=True)[0]:
                logging.warning("Attached %s back after a failed SYSTEM %s", name, statement)

    def _run(self) -> None:
        """Main loop that runs in the background thread."""
        logging.info("Random disruptor started (interval: %.1fs)", self._interval)
        # Picked from uniformly, one per iteration. The pause is the only one whose effect
        # outlives the iteration that started it: it holds a background operation off
        # server-wide for up to `_SYSTEM_STATEMENT_PAUSE_MAX` seconds.
        disruptions = (
            self._kill_random_query,
            self._kill_random_client,
            self._kill_random_mutation,
            self._kill_random_transaction,
            self._pause_random_operation,
            self._drop_random_cache,
            self._run_one_shot_statement,
            self._reload_random_dictionary,
            self._refresh_or_cancel_random_view,
            self._restart_random_replica,
        )
        while not self._stop_event.is_set():
            disruption = random.choice(disruptions)
            try:
                disruption()
            except Exception as e:
                # A broken disruption must not end the thread and with it every other one.
                logging.warning("Random disruption %s failed: %s: %s", disruption.__name__, type(e).__name__, e)
            self._stop_event.wait(self._interval)
        logging.info("Random disruptor stopped")

    def start(self) -> None:
        """Start the background disruptor thread."""
        if self._thread is not None:
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """Stop the background disruptor thread."""
        if self._thread is None:
            return
        self._stop_event.set()
        # Outlast one full in-flight iteration: the stop flag is only checked between the
        # SELECT and the kill, so a request arriving just after that check still has to
        # wait out the kill client call. The caller goes on to the hung check and
        # DROP DATABASE, which must not race a disruptor that is still running.
        self._thread.join(timeout=self._JOIN_TIMEOUT)
        if self._thread.is_alive():
            # Keep the handle so a later start() cannot spawn a second disruptor.
            logging.error("Random disruptor did not stop in time")
            return
        self._thread = None


# The protocols for `clickhouse-test --protocols`.
STRESS_PROTOCOLS = [
    "native",
    "native_tls",
    "http",
    "https",
    "mysql",
    "postgresql",
    "grpc",
    "arrowflight",
    "ssh",
    "webterminal",
]


def get_options(i: int, upgrade_check: bool, encrypted_storage: bool) -> str:
    options = []
    client_options = []

    if upgrade_check:
        # Disable settings randomization for upgrade checks to prevent test failures caused by missing settings in old version
        options.append("--no-random-settings")
        options.append("--no-random-merge-tree-settings")

    if i > 0:
        options.append("--order=random")

    if i % 3 == 2 and not upgrade_check:
        client_options.extend(
            [
                # For Replicated database
                "distributed_ddl_output_mode=none",
                "database_replicated_always_detach_permanently=1",
            ]
        )
        options.extend(
            [
                "--replicated-database",
                "--database",
                f"test_{i}",
            ]
        )

    # If database name is not specified, new database is created for each functional test.
    # Run some threads with one database for all tests.
    if i % 2 == 1:
        options.append(f" --database=test_{i}")

    if i % 3 == 1:
        client_options.append("join_use_nulls=1")

    if i % 2 == 1:
        # `join_algorithm` accepts a comma-separated priority list: for each query the
        # first applicable algorithm is used. Pick a random subset in random order, so
        # every algorithm meets every worker mode (plain, join_use_nulls, replicated
        # database) and the multi-algorithm fallback paths are covered too.
        join_algorithms = [
            "hash",
            "parallel_hash",
            "partial_merge",
            "full_sorting_merge",
            "grace_hash",
            "auto",
        ]
        if not upgrade_check:
            # The Upgrade check runs the pre-upgrade load against the previous
            # release server, which rejects join_algorithm values it does not
            # know yet and would fail every query, so skip the values that are
            # newer than the previous release.
            join_algorithms += ["parallel_full_sorting_merge", "inequality"]
        selected = random.sample(
            join_algorithms, k=random.randint(1, len(join_algorithms))
        )
        if selected == ["inequality"]:
            # `inequality` applies only to joins with inequality conditions; alone it would fail every plain
            # equality join with NOT_IMPLEMENTED.
            selected.append("hash")
        client_options.append("join_algorithm='{}'".format(",".join(selected)))
        if selected[0] == "auto":
            # The low limit makes auto switch from hash to partial_merge. It is safe
            # only when auto is actually selected: the planner takes the first
            # buildable algorithm from the list, and max_rows_in_join applies to
            # every join implementation, so with e.g. 'hash,auto' the hash join
            # would run under the cap and fail with SET_SIZE_LIMIT_EXCEEDED.
            client_options.append("max_rows_in_join=1000")

    # Rarely enable the query cache; independently, half the time also pin the
    # `*_overflow_mode` settings to 'throw'.
    if i > 0 and random.random() < 1 / 15:
        client_options.append("use_query_cache=1")
        client_options.append("query_cache_nondeterministic_function_handling='ignore'")
        client_options.append("query_cache_system_table_handling='ignore'")
        if random.random() < 1 / 2:
            client_options.append("read_overflow_mode='throw'")
            client_options.append("read_overflow_mode_leaf='throw'")
            client_options.append("group_by_overflow_mode='throw'")
            client_options.append("sort_overflow_mode='throw'")
            client_options.append("result_overflow_mode='throw'")
            client_options.append("timeout_overflow_mode='throw'")
            client_options.append("set_overflow_mode='throw'")
            client_options.append("join_overflow_mode='throw'")
            client_options.append("transfer_overflow_mode='throw'")
            client_options.append("distinct_overflow_mode='throw'")

    if i % 5 == 1:
        client_options.append("memory_tracker_fault_probability=0.05")
        # Write sampled allocations to system.trace_log as MemorySample. users.d/memory_profiler.xml
        # sets memory_profiler_step and max_untracked_memory but leaves this at 0, so allocation
        # sampling is off in every stress run today.
        client_options.append("memory_profiler_sample_probability=0.05")

    if i % 5 == 1:
        client_options.append(
            "merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability=0.05"
        )

    if i % 5 == 3:
        # Keeper fault injection: every replicated INSERT commit and every BACKUP/RESTORE
        # coordination step can draw a fault, exercising the retry and dedup logic.
        # users.d/insert_keeper_retries.xml already sets 0.01 server-wide, so only a higher
        # value adds anything here; it also raises insert_keeper_max_retries to 100.
        client_options.append("insert_keeper_fault_injection_probability=0.05")
        # Not set anywhere by default, so any non-zero value is new coverage.
        client_options.append("backup_restore_keeper_fault_injection_probability=0.05")
        # Fault after the ReplicatedMergeTree metadata is written to Keeper but before the
        # table is created, exercising dropIfEmpty() cleanup and re-creation over the leftover
        # znodes. This one throws instead of retrying, and a CREATE is far rarer than an INSERT
        # commit, so it gets a higher probability than the two above but stays low.
        client_options.append(
            "create_replicated_merge_tree_fault_injection_probability=0.1"
        )

    if i % 2 == 1 and not upgrade_check:
        client_options.append("group_by_use_nulls=1")

    # Widen NULL coverage the way join_use_nulls/group_by_use_nulls do: each of these rewrites
    # a broad query class (IN evaluation, every CAST, every aggregate over an empty set).
    # Independent draws so the three can combine, up to all three on one worker. Not keyed on
    # `i`: --num-parallel is min(8, cpu_count()), so the earlier `i % 7 == 4` / `i % 7 == 6`
    # arms never fired at all on a runner with fewer than 5 and 7 cores.
    # https://github.com/ClickHouse/ClickHouse/issues/112032 needs to be fixed to enable transform_null_in
    #if random.random() < 1 / 3:
    #    client_options.append("transform_null_in=1")
    # The upgrade check runs this load against the previous release's server. Before #119385
    # (26.9) a sorting key such as `CAST(json.b, 'String')` is matched to the same expression
    # in `ORDER BY` by name and arity only, although under `cast_keep_nullable = 1` the query
    # types it `Nullable(String)` while the key is `String`; read-in-order with
    # `read_in_order_use_virtual_row = 1` then aborts the shipped server with
    # `Logical error: Virtual row has different type` (`03277_json_subcolumns_in_primary_key`).
    if random.random() < 1 / 3 and not upgrade_check:
        client_options.append("cast_keep_nullable=1")
    if random.random() < 1 / 3:
        client_options.append("aggregate_functions_null_for_empty=1")

    # TODO: Enable implicit_transaction back after the issue with `assertHasValidVersionMetadata` will be fixed:
    # https://play.clickhouse.com/play?user=play&run=1#U0VMRUNUIGNoZWNrX3N0YXJ0X3RpbWUsIGNoZWNrX25hbWUsIHRlc3RfbmFtZSwgcmVwb3J0X3VybApGUk9NIGNoZWNrcwpXSEVSRSAxCiAgICBBTkQgY2hlY2tfc3RhcnRfdGltZSA+PSBub3coKSAtIElOVEVSVkFMIDEwIERBWQogICAgQU5EIChoZWFkX3JlZiA9ICdtYXN0ZXInIEFORCBzdGFydHNXaXRoKGhlYWRfcmVwbywgJ0NsaWNrSG91c2UvJykpCiAgICBBTkQgdGVzdF9zdGF0dXMgIT0gJ1NLSVBQRUQnCiAgICBBTkQgKHRlc3Rfc3RhdHVzIExJS0UgJ0YlJyBPUiB0ZXN0X3N0YXR1cyBMSUtFICdFJScpCiAgICBBTkQgY2hlY2tfc3RhdHVzICE9ICdzdWNjZXNzJwogICAgQU5EIGNoZWNrX25hbWUgTk9UIExJS0UgJ2xpYkZ1enplciUnCiAgICBBTkQgY2hlY2tfbmFtZSAhPSAnQ2xpY2tIb3VzZSBLZWVwZXIgSmVwc2VuJwogICAgQU5EIHRlc3RfbmFtZSBMSUtFICclYXNzZXJ0SGFzVmFsaWRWZXJzaW9uTWV0YWRhdGElJwpPUkRFUiBCWSBjaGVja19zdGFydF90aW1lIERFU0M=

    if random.random() < 0.1:
        client_options.append("optimize_trivial_approximate_count_query=1")

    if random.random() < 0.3:
        client_options.append(f"http_make_head_request={random.randint(0, 1)}")

    # TODO: After release 24.3 use ignore_drop_queries_probability for both
    #       stress test and upgrade check
    if not upgrade_check:
        client_options.append("ignore_drop_queries_probability=0.2")

    if random.random() < 0.2:
        client_options.append("enable_parallel_replicas=1")
        client_options.append("max_parallel_replicas=3")
        client_options.append("cluster_for_parallel_replicas='parallel_replicas'")
        client_options.append("parallel_replicas_for_non_replicated_merge_tree=1")
        # Ship serialized query plans to the replicas instead of query text. The upgrade
        # check's only test load runs against the previous release, so a failure on this
        # path there cannot be fixed by any change to master.
        if random.random() < 1 / 2 and not upgrade_check:
            client_options.append("serialize_query_plan=1")

    if random.random() < 0.2:
        client_options.append(
            f"query_plan_join_swap_table={random.choice(['auto', 'false', 'true'])}"
        )
        client_options.append(
            f"query_plan_optimize_join_order_limit={random.randint(0, 64)}"
        )

    if random.random() < 0.2 and not upgrade_check:
        client_options.append(
            f"compatibility='{random.randint(20, 26)}.{random.randint(1, 12)}'"
        )

    if random.random() < 0.3:
        options.append("--replace-log-memory-with-mergetree")

    if random.random() < 0.2:
        client_options.append("async_insert=1")
        # Fire-and-forget `wait_for_async_insert=0` is never set: the INSERT returns before the
        # flush lands, so any test that inserts then selects reads an empty table, which fails
        # the smoke check.

    if random.random() < 0.05:
        client_options.append("enable_join_runtime_filters=1")

    # A 26.8 setting: the pre-upgrade load of the upgrade check runs against the previous
    # release server, which may reject it as unknown.
    if random.random() < 0.2 and not upgrade_check:
        client_options.append("enable_cascades_optimizer=1")

    if random.random() < 0.2:
        client_options.append("apply_mutations_on_fly=1")

    if random.random() < 0.2:
        # Collect per-query metrics every 100ms instead of the default 1000ms.
        client_options.append("query_metric_log_interval=100")

    if random.random() < 0.2:
        # users.d/opentelemetry.xml already traces 10% of queries; this gives those traces one
        # span per processor instead of one per query, multiplying the span volume.
        client_options.append("opentelemetry_trace_processors=1")

    if random.random() < 0.2:
        client_options.append("network_compression_method='zstd'")

    if random.random() < 0.2:
        # Route DELETE FROM and ALTER UPDATE through lightweight updates (patch parts) instead
        # of heavy mutations. The `*_force` variants fail where patch parts are unsupported, so
        # they stay the rare arm.
        delete_mode = (
            "lightweight_update_force"
            if random.random() < 0.25
            else "lightweight_update"
        )
        update_mode = (
            "lightweight_force" if random.random() < 0.25 else "lightweight"
        )
        client_options.append(f"lightweight_delete_mode='{delete_mode}'")
        client_options.append(f"alter_update_mode='{update_mode}'")
        client_options.append(
            f"update_parallel_mode='{random.choice(['sync', 'auto'])}'"
        )

    if random.random() < 0.2:
        # Sleep before each `MergeTree` storage snapshot, widening the window in which the
        # concurrent merges, mutations and `ALTER`s change the parts under the query.
        client_options.append(
            f"merge_tree_storage_snapshot_sleep_ms={random.choice([1, 5, 20])}"
        )

    # Detach and attach back each idle table of the current database with this probability before
    # every query. Does nothing in a `Replicated` database, and the previous release may not have it.
    if i % 3 != 2 and not upgrade_check and random.random() < 0.3:
        # A database shared by all tests of a worker has many tables, so keep it low there.
        probability = 0.01 if i % 2 == 1 else random.choice([0.01, 0.1, 0.5])
        client_options.append(
            f"reattach_tables_before_query_execution_probability={probability}"
        )

    if random.random() < 0.2:
        # Dependent materialized views are written in parallel instead of sequentially.
        client_options.append("parallel_view_processing=1")

    if random.random() < 0.2:
        # Rewrite IN/JOIN to GLOBAL IN/GLOBAL JOIN; pays off in the replicated-database and
        # parallel-replicas workers.
        client_options.append("prefer_global_in_and_join=1")

    # `extremes=1` is never set: it appends an extremes block (blank line, then the min
    # and max rows) to every result, so no reference matches.

    # dpsize' - implements DPsize algorithm currently only for Inner joins. So it may not work in some tests.
    # That is why we use it with fallback to 'greedy'.
    join_order_algorithm_combinations = ["greedy", "dpsize,greedy", "greedy,dpsize"]
    client_options.append(
        f"query_plan_optimize_join_order_algorithm={random.choice(join_order_algorithm_combinations)}"
    )

    # Pin max_parser_backtracks on the client command line. Its pre-24.3 default is 0, so the
    # randomized compatibility='NN.N' above reverts it to 0 in the client, which then sends 0 to
    # the server and trips the <min>1</min> limit-recursion constraint on every query. A
    # command-line value survives applyCompatibilitySetting, unlike a users.d profile value.
    client_options.append("max_parser_backtracks=1000000")

    if client_options:
        options.append(" --client-option " + " ".join(client_options))

    return " ".join(options)


def install_thread_pool_fault_injection() -> None:
    """Install `cannot_allocate_thread_injection.xml` and reload config so
    `cannot_allocate_thread_fault_injection_probability` becomes active.
    Fail-close on persistent reload failure or inactive setting after reload."""
    src = "/repo/tests/config/config.d/cannot_allocate_thread_injection.xml"
    dst = "/etc/clickhouse-server/config.d/cannot_allocate_thread_injection.xml"

    if not os.path.exists(src):
        raise RuntimeError(f"Thread-pool fault-injection source config not found at {src}")

    logging.info("Installing thread-pool fault-injection config: %s -> %s", src, dst)
    subprocess.run(["ln", "-sf", src, dst], check=True)
    if not call_with_retry(make_query_command("SYSTEM RELOAD CONFIG"), timeout=30, retry_count=5):
        # Fail-close before the verify query: a stale non-zero probability left
        # over from an earlier reload would otherwise mask the reload failure.
        raise RuntimeError(
            "SYSTEM RELOAD CONFIG failed after all retries; "
            "cannot activate thread-pool fault injection"
        )

    # The reload succeeded, but still verify the injector probability is
    # actually non-zero. The verify query gets the same retry treatment as the
    # reload itself: right after `SYSTEM RELOAD CONFIG` a debug server under
    # ThreadFuzzer can be slow enough to exceed the client's 15 s
    # `receive_timeout`, and a single timeout here must not kill the whole
    # stress job.
    verify_query = make_query_command(
        "SELECT value FROM system.server_settings "
        "WHERE name = 'cannot_allocate_thread_fault_injection_probability'"
    )
    retry_count = 5
    value = ""
    for i in range(retry_count):
        try:
            value = check_output(verify_query, shell=True, timeout=30, text=True).strip()
            break
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as e:
            if i + 1 == retry_count:
                raise
            logging.info("Verify query failed (%s), retrying", str(e))
            time.sleep(i)
    if not value or float(value) <= 0:
        raise RuntimeError(
            f"cannot_allocate_thread_fault_injection_probability is {value!r} after reload"
        )
    logging.info("Thread-pool fault injection active: probability=%s", value)


def enable_mutation_delay_failpoint() -> None:
    """Enable `mutate_task_random_sleep_in_prepare`, so tests that `ALTER` without waiting
    routinely read parts the mutation has not rewritten yet. Reads over such parts resolve
    columns with the part's own (older) type, a state that mutations normally close too
    quickly to test (see #113925).
    Fail-close on persistent failure or if the failpoint is still off afterwards."""
    call_with_retry(
        make_query_command(f"SYSTEM ENABLE FAILPOINT {MUTATION_DELAY_FAILPOINT}")
    )

    # Fail-close: `call_with_retry` is silent when all its retries fail, so verify that the
    # failpoint really became active instead of silently losing the coverage.
    verify_query = make_query_command(
        f"SELECT enabled FROM system.fail_points WHERE name = '{MUTATION_DELAY_FAILPOINT}'"
    )
    enabled = check_output(verify_query, shell=True, timeout=30, text=True).strip()
    if enabled != "1":
        raise RuntimeError(
            f"Failpoint {MUTATION_DELAY_FAILPOINT} is not enabled after "
            f"SYSTEM ENABLE FAILPOINT: system.fail_points.enabled is {enabled!r}"
        )
    logging.info("Mutation-delay failpoint active: %s", MUTATION_DELAY_FAILPOINT)


def disable_mutation_delay_failpoint() -> None:
    """Disable `mutate_task_random_sleep_in_prepare` before the hung check, so the
    mutations still pending drain at full speed. Fail-close, mirroring
    `enable_mutation_delay_failpoint`: verify through `system.fail_points` that the
    failpoint is really off instead of trusting best-effort `call_with_retry`. Binaries
    that do not register the failpoint at all (e.g. the old binary in upgrade check,
    where `SYSTEM DISABLE FAILPOINT` would throw on the unknown name) are skipped."""
    probe_query = make_query_command(
        f"SELECT enabled FROM system.fail_points WHERE name = '{MUTATION_DELAY_FAILPOINT}'"
    )
    registered = check_output(probe_query, shell=True, timeout=30, text=True).strip()
    if not registered:
        logging.info(
            "Failpoint %s is not registered by this binary, nothing to disable",
            MUTATION_DELAY_FAILPOINT,
        )
        return
    call_with_retry(
        make_query_command(f"SYSTEM DISABLE FAILPOINT {MUTATION_DELAY_FAILPOINT}")
    )
    enabled = check_output(probe_query, shell=True, timeout=30, text=True).strip()
    if enabled != "0":
        raise RuntimeError(
            f"Failpoint {MUTATION_DELAY_FAILPOINT} is still enabled after "
            f"SYSTEM DISABLE FAILPOINT: system.fail_points.enabled is {enabled!r}; "
            "the hung check would run with mutations still delayed"
        )
    logging.info("Mutation-delay failpoint disabled: %s", MUTATION_DELAY_FAILPOINT)


def run_func_test(
    cmd: str,
    output_prefix: Path,
    num_processes: int,
    skip_tests_option: str,
    global_time_limit: int,
    upgrade_check: bool,
    encrypted_storage: bool,
    disruptor: Optional["RandomDisruptor"] = None,
) -> List[Popen]:
    upgrade_check_option = "--upgrade-check" if upgrade_check else ""
    encrypted_storage_option = "--encrypted-storage" if encrypted_storage else ""
    global_time_limit_option = (
        f"--global_time_limit={global_time_limit}" if global_time_limit else ""
    )
    # --stress-tests loops until global_time_limit; cap the smoke check so
    # clickhouse-test exits on its own within the execute_bash timeout (180s).
    smoke_time_limit = min(global_time_limit, 120) if global_time_limit else 120
    smoke_time_limit_option = f"--global_time_limit={smoke_time_limit}"
    # Every `.sql` test of the stress run goes over a random protocol, to send the randomized and
    # fuzzed load to every protocol handler of the server. Not in the smoke check, which compares
    # results with the references. Not in the upgrade check: its load runs against the previous
    # release, which may lack a protocol (and its server configuration).
    protocols_option = "" if upgrade_check else f"--protocols={','.join(STRESS_PROTOCOLS)}"

    output_paths = [
        output_prefix / f"stress_test_run_{i}.txt" for i in range(num_processes)
    ]
    pipes = []
    commands = []
    logging.info("Smoke check")
    for i, path in enumerate(output_paths):
        # Validate that simple tests work across all randomizations.
        # IF THIS FAILS, THE STRESS TESTS ARE BROKEN
        options = get_options(i, upgrade_check, encrypted_storage)
        base_command = (
            f"{cmd} --stress-tests {options} "
            f"{skip_tests_option} {upgrade_check_option} {encrypted_storage_option} "
        )
        full_command = f"{base_command} {global_time_limit_option} {protocols_option} "
        commands.append(full_command)
        # Smoke check: disable AST fuzzer (fuzzed queries produce expected
        # errors in stderr) and cap global_time_limit so clickhouse-test
        # exits on its own within the execute_bash timeout.
        smoke_command = base_command.replace(
            "--client-option ", "--client-option ast_fuzzer_runs=0 ", 1
        ) + f" {smoke_time_limit_option} "
        check_command = (
            smoke_command
            + "--server-logs-level fatal --jobs 1 00001_select_1 00234_disjunctive_equality_chains_optimization"
        )
        logging.info(check_command)
        try:
            execute_bash(check_command, timeout=180)
        except subprocess.CalledProcessError as e:
            logging.info("Smoke check stdout:\n%s", e.stdout)
            logging.info("Smoke check stderr:\n%s", e.stderr)

            # Thread-pool fault injection is off during smoke check, so the
            # tolerated transients are ZK fault injection + per-worker
            # `memory_tracker_fault_probability` only.
            ignored_errors = [
                "Query memory tracker: fault injected",
                "KEEPER_EXCEPTION",
                "DATABASE_REPLICATION_FAILED",
                "QUERY_WAS_CANCELLED",
                "UNKNOWN_STATUS_OF_INSERT",
            ]
            if any(err in e.stdout or err in e.stderr for err in ignored_errors):
                logging.warning(
                    f"Detected known transient error, ignoring: {ignored_errors}"
                )
                continue
            raise RuntimeError(
                f"Smoke check failed (exit code {e.returncode}):\n"
                f"Command: {e.cmd}\n"
                f"stdout:\n{e.stdout}\n"
                f"stderr:\n{e.stderr}"
            ) from e

    # Smoke check passed: activate thread-pool fault injection for the real
    # stress test. Upgrade-check never had it (old binary may not support
    # the setting), so keep that behavior.
    if not upgrade_check:
        install_thread_pool_fault_injection()

        # Delay every background mutation by a bounded random amount.
        # Not in upgrade check: the old binary may not know the failpoint.
        enable_mutation_delay_failpoint()

    # Start the disruptor after smoke check completes, before actual stress test
    if disruptor is not None:
        disruptor.start()

    logging.info("Run stress tests")
    for i, path in enumerate(output_paths):
        with open(path, "w", encoding="utf-8") as op:
            command = commands[i]
            logging.info("Run func tests '%s'", command)
            # pylint:disable-next=consider-using-with
            pipes.append(Popen(command, shell=True, stdout=op, stderr=op))
            time.sleep(0.5)

    logging.info("Will wait functests to finish")
    while True:
        retcodes = []
        for p in pipes:
            if p.poll() is not None:
                retcodes.append(p.returncode)
        if len(retcodes) == len(pipes):
            break
        logging.info("Finished %s from %s processes", len(retcodes), len(pipes))
        time.sleep(5)

    return pipes


def compress_stress_logs(output_path: Path, files_prefix: str) -> None:
    """Archive the per-process `clickhouse-test` logs into a single file.

    A log can still be growing while it is archived: when the global time
    limit is reached, `clickhouse-test` force-kills its workers and exits,
    but a worker - or a `clickhouse client` the worker spawned - can outlive
    it and keep appending through the inherited stdout descriptor. `tar`
    notices the size change and exits with `TAR_EXIT_DIFFERS`, which used to
    fail the whole stress test job right before the hung check, even though
    the archive itself is written and only the tail of one log is missing.
    Only a fatal `tar` status is treated as a failure here.
    """
    archive = "stress_run_logs.tar.zst"
    result = subprocess.run(
        f"cd {output_path} && tar --zstd --create --file={archive} {files_prefix}*",
        shell=True,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode == TAR_EXIT_DIFFERS:
        logging.warning(
            "Some logs changed while %s was being created: %s",
            archive,
            result.stderr.strip(),
        )
    elif result.returncode != 0:
        raise RuntimeError(
            f"Failed to create {archive}, tar exit code {result.returncode}:\n"
            f"{result.stdout}\n{result.stderr}"
        )

    # Not chained after `tar` with `&&`: the logs have to be removed on the
    # `TAR_EXIT_DIFFERS` path as well, otherwise they are uploaded twice.
    for path in output_path.glob(f"{files_prefix}*"):
        path.unlink()


def call_with_retry(
    query: str, timeout: int | float = 30, retry_count: int = 5
) -> bool:
    """Return whether the command eventually succeeded, so that callers which
    must not proceed after a persistent failure can fail close instead of
    silently continuing."""
    logging.info("Running command: %s", str(query))
    for i in range(retry_count):
        try:
            code = call(query, shell=True, stderr=STDOUT, timeout=timeout)
        except subprocess.TimeoutExpired:
            logging.info("Command timed out after %s seconds, retrying", str(timeout))
            time.sleep(i)
            continue
        if code != 0:
            logging.info("Command returned %s, retrying", str(code))
            time.sleep(i)
        else:
            return True
    return False


def execute_bash(full_command, timeout=120):
    try:
        result = subprocess.run(
            full_command,
            shell=True,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=True,
        )
        logging.info(result.stdout)
        return result.stdout
    except subprocess.CalledProcessError as e:
        # Display output before raising the exception as requested
        logging.info("Test failed. Captured Output:")
        logging.info(e.stdout)
        logging.info(e.stderr)
        raise
    except subprocess.TimeoutExpired as e:
        logging.info(f"Test timed out. Partial output:\n{e.stdout}")
        raise


def make_query_command(query: str) -> str:
    return (
        f'clickhouse client -q "{query}" --receive_timeout=15 --max_untracked_memory=1Gi '
        "--memory_profiler_step=1Gi --max_memory_usage_for_user=0 --max_memory_usage_in_client=1000000000 "
        "--enable-progress-table-toggle=0 "
        "--ast_fuzzer_runs=0",
    )


def detach_databases_in_background(
    databases: List[str], max_clients: int
) -> Tuple[List[threading.Thread], "queue.SimpleQueue[str]"]:
    """`DETACH DATABASE` each of `databases` in daemon threads, with at most `max_clients` clients at a
    time: each client is a whole `clickhouse` process, charged to the memory of the server's container.
    Returns the threads and the queue of the databases not issued yet."""
    pending: "queue.SimpleQueue[str]" = queue.SimpleQueue()
    for database in databases:
        pending.put(database)

    def detach() -> None:
        while True:
            try:
                database = pending.get_nowait()
            except queue.Empty:
                return
            try:
                call(make_query_command(f"DETACH DATABASE {database}"), shell=True)
            except OSError as ex:
                logging.error("Failed to start DETACH DATABASE %s: %s", database, ex)

    workers = [
        threading.Thread(target=detach, daemon=True)
        for _ in range(min(max_clients, len(databases)))
    ]
    for worker in workers:
        worker.start()
    return workers, pending


def stop_detaching(
    workers: List[threading.Thread], pending: "queue.SimpleQueue[str]", timeout: float
) -> bool:
    """Issue no more `DETACH DATABASE` and wait up to `timeout` seconds for the clients still running.
    Returns whether all of them exited."""
    left = 0
    while True:
        try:
            pending.get_nowait()
        except queue.Empty:
            break
        left += 1
    if left:
        logging.warning("%d databases stay attached: DETACH did not keep up", left)
    deadline = time.time() + timeout
    for worker in workers:
        worker.join(max(0.0, deadline - time.time()))
    return not any(worker.is_alive() for worker in workers)


def serving_server_pid() -> str:
    """The PID of the process that serves. With the filesystem isolation and `CAP_SYS_ADMIN`, the pid file has the PID
    of its supervisor, whose child is the init of the PID namespace, whose child is the watchdog or the server."""

    def comm(pid: str) -> str:
        return Path(f"/proc/{pid}/comm").read_text().strip()

    def first_child(pid: str) -> str:
        return Path(f"/proc/{pid}/task/{pid}/children").read_text().split()[0]

    pid = Path("/var/run/clickhouse-server/clickhouse-server.pid").read_text().strip()
    if comm(pid) == "clickhouse-isol":
        pid = first_child(first_child(pid))
        if comm(pid) == "ClickHouseWatch":
            pid = first_child(pid)
    return pid


def prepare_for_hung_check(drop_databases: bool, max_clients: int) -> bool:
    # FIXME this function should not exist, but...

    # We attach gdb to clickhouse-server before running tests
    # to print stacktraces of all crashes even if clickhouse cannot print it for some reason.
    # However, it obstructs checking for hung queries.
    logging.info("Will terminate gdb (if any)")
    call_with_retry("kill -TERM $(pidof gdb)")
    call_with_retry(
        "timeout 50s tail --pid=$(pidof gdb) -f /dev/null || kill -9 $(pidof gdb) ||:",
        timeout=60,
    )
    # Ensure that process exists
    if (
        call(
            "kill -0 $(cat /var/run/clickhouse-server/clickhouse-server.pid)",
            shell=True,
        )
        != 0
    ):
        raise ServerDied("clickhouse-server process does not exist")
    # Sometimes there is a message `Child process was stopped by signal 19` in logs after stopping gdb
    call_with_retry(
        f"kill -CONT {serving_server_pid()} && clickhouse client --receive_timeout=5 -q 'SELECT 1 FORMAT Null'"
    )

    # ThreadFuzzer significantly slows down server and causes false-positive hung check failures
    call_with_retry(make_query_command("SYSTEM STOP THREAD FUZZER"))
    # Stop delaying mutations, so the ones still pending drain at full speed. Fail-close:
    # the hung check must not run with the delay still armed, and a binary that does not
    # register the failpoint (e.g. the old binary in upgrade check) is skipped.
    disable_mutation_delay_failpoint()
    # Some tests execute SYSTEM STOP MERGES or similar queries.
    # It may cause some ALTERs to hang.
    # Possibly we should fix tests and forbid to use such queries without specifying table.
    call_with_retry(make_query_command("SYSTEM START MERGES"))
    call_with_retry(make_query_command("SYSTEM START DISTRIBUTED SENDS"))
    call_with_retry(make_query_command("SYSTEM START TTL MERGES"))
    call_with_retry(make_query_command("SYSTEM START MOVES"))
    call_with_retry(make_query_command("SYSTEM START FETCHES"))
    call_with_retry(make_query_command("SYSTEM START REPLICATED SENDS"))
    call_with_retry(make_query_command("SYSTEM START REPLICATION QUEUES"))
    call_with_retry(make_query_command("SYSTEM START VIEWS"))
    # Stopped only by the random disruptor.
    call_with_retry(make_query_command("SYSTEM START CLEANUP"))
    call_with_retry(make_query_command("SYSTEM START PULLING REPLICATION LOG"))
    call_with_retry(make_query_command("SYSTEM DROP MARK CACHE"))

    # Kill other queries which known to be slow
    # It's query from 01232_preparing_sets_race_condition_long,
    # it may take up to 1000 seconds in slow builds
    call_with_retry(
        make_query_command("KILL QUERY WHERE query LIKE 'insert into tableB select %'")
    )
    # Long query from 00084_external_agregation
    call_with_retry(
        make_query_command(
            "KILL QUERY WHERE query LIKE 'SELECT URL, uniq(SearchPhrase) AS u FROM "
            "test.hits GROUP BY URL ORDER BY u %'"
        )
    )
    # Long query from 02136_kill_scalar_queries
    call_with_retry(
        make_query_command(
            "KILL QUERY WHERE query LIKE "
            "'SELECT (SELECT number FROM system.numbers WHERE number = 1000000000000)%'"
        )
    )

    detach_workers: List[threading.Thread] = []
    unissued: "queue.SimpleQueue[str]" = queue.SimpleQueue()
    if drop_databases:
        for i in range(5):
            try:
                # Here we try to drop all databases in async mode.
                # If some queries really hung, than drop will hung too.
                # Otherwise we will get rid of queries which wait for background pool.
                # It can take a long time on slow builds (more than 900 seconds).
                #
                # Also specify max_untracked_memory to allow 1GiB of memory to overcommit.
                databases = (
                    check_output(
                        make_query_command("SHOW DATABASES"), shell=True, timeout=30
                    )
                    .decode("utf-8")
                    .strip()
                    .split()
                )
                break
            except Exception as ex:
                logging.error(
                    "Failed to SHOW or DROP databases, will retry %s", str(ex)
                )
                time.sleep(i)
        else:
            raise RuntimeError(
                "Cannot drop databases after stress tests. Probably server consumed "
                "too much memory and cannot execute simple queries"
            )
        detach_workers, unissued = detach_databases_in_background(
            [db for db in databases if db not in KEEP_DATABASES], max_clients
        )

    # Wait for last queries to finish if any, not longer than 300 seconds
    cutoff_time = time.time() + 300
    while time.time() < cutoff_time:
        try:
            queries = int(
                check_output(
                    make_query_command(
                        "SELECT count() FROM system.processes WHERE query NOT LIKE '%FROM system.processes%'"
                    ),
                    shell=True,
                    stderr=STDOUT,
                    timeout=30,
                )
                .decode("utf-8")
                .strip()
            )
        except Exception as ex:
            # A server at its memory limit refuses connections for a few seconds at a time.
            output = getattr(ex, "output", None) or b""
            logging.warning(
                "Failed to count running queries, will retry until the cutoff: %s %s",
                ex,
                output.decode("utf-8", errors="replace").strip(),
            )
        else:
            if queries == 0 and not any(worker.is_alive() for worker in detach_workers):
                break
        time.sleep(1)

    long_running = "elapsed > 300"
    if detach_workers:
        if not stop_detaching(detach_workers, unissued, timeout=60):
            return True
        # No DETACH client is left, so a DETACH still running is stuck or slow, whatever its age.
        long_running += " OR query LIKE 'DETACH DATABASE %'"

    # Even if all clickhouse-test processes are finished, there are probably some sh scripts,
    # which still run some new queries. Let's ignore them.
    try:
        output = (
            check_output(
                make_query_command(
                    f"SELECT count() FROM system.processes where {long_running}"
                ),
                shell=True,
                stderr=STDOUT,
                timeout=30,
            )
            .decode("utf-8")
            .strip()
        )
        if int(output) == 0:
            return False
    except Exception as ex:
        logging.error("Failed to check for long running queries: %s", str(ex))
    return True


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="ClickHouse script for running stresstest"
    )
    parser.add_argument("--test-cmd", default="/usr/bin/clickhouse-test")
    parser.add_argument("--skip-func-tests", default="")
    parser.add_argument(
        "--server-log-folder", default="/var/log/clickhouse-server", type=Path
    )
    parser.add_argument("--output-folder", type=Path)
    parser.add_argument("--global-time-limit", type=int, default=1800)
    parser.add_argument("--num-parallel", type=int, default=min(8, cpu_count()))
    parser.add_argument("--upgrade-check", action="store_true")
    parser.add_argument("--hung-check", action="store_true", default=False)
    # make sense only for hung check
    parser.add_argument("--drop-databases", action="store_true", default=False)
    parser.add_argument(
        "--encrypted-storage", type=lambda x: bool(int(x)), default=False
    )
    parser.add_argument(
        "--no-random-disruptor",
        # Kept as an alias: the flag shipped under the old name, back when the thread only
        # killed queries.
        "--no-random-query-killer",
        dest="no_random_disruptor",
        action="store_true",
        default=False,
        help="Disable the random disruptor during stress test: query/client/mutation kills, "
        "pauses of background operations and listeners, cache drops, Keeper reconnects, "
        "replica restarts, dictionary reloads and view refreshes",
    )
    return parser.parse_args()


HUNG_CHECK_DEADLOCK = "Hung check failed, possible deadlock found"


def hung_check_failure_name(hung_check_log: Path) -> str:
    """Name the hung-check failure after the outcome it actually reached.

    A hung check that fails is not always a hang. The variant seen regularly in
    CI is a server that is alive and answers every connection with an error --
    most often `MEMORY_LIMIT_EXCEEDED`, because the global memory tracker sits
    far above the memory the process really uses, so every allocation fails
    down to the zero-byte check at the start of a connection. `clickhouse-test`
    then never reaches the processlist and reports no hung query at all. Filing
    that under "possible deadlock found" sends investigators after a hang that
    does not exist and hides how often the memory tracker breaks, so report it
    as itself.

    The name is taken from the terminal outcome `clickhouse-test` prints, not
    from any error the log happens to mention along the way: a run whose early
    retries hit the memory tracker but which ended on a refused connection is
    not the memory-tracker case. Every place where a rejection is the terminal
    outcome -- the startup probe, the processlist query of the hung check
    itself, which a run that started fine can still be rejected on, and any
    other query of the runner, such as the setup queries right after the
    startup probe, whose error ends the run -- prints the same
    `Server rejects queries.` marker, followed by which query was rejected.
    The row is named after that: only a rejected startup probe says
    that every query was rejected, because when the processlist query is the
    one rejected, the version query and the preparation queries before it did
    go through.
    """
    rejected = ""
    try:
        with open(hung_check_log, "r", encoding="utf-8", errors="replace") as log:
            for line in log:
                # The processlist was reached and did show hung queries: a hang,
                # whatever else the log holds.
                if "Found hung queries in processlist" in line:
                    return HUNG_CHECK_DEADLOCK
                # Printed once, at the end of the run, and only when the
                # server answered with an error rather than failing to be
                # reached at all.
                if "Server rejects queries." in line:
                    rejected = line
    except OSError as ex:
        logging.warning("Failed to read %s: %s", hung_check_log, ex)
        return HUNG_CHECK_DEADLOCK

    if not rejected:
        return HUNG_CHECK_DEADLOCK

    # What follows the marker says which query was rejected.
    rejected = rejected.split("Server rejects queries.", 1)[1].strip()
    if rejected.startswith("Cannot query the server version"):
        name = "Server rejects all queries"
    elif rejected.startswith("Cannot get the processlist size"):
        name = "Server rejects the processlist query"
    else:
        name = "Server rejects queries"

    # Keep the error name, so that a memory tracker above the real usage and a
    # thread pool that cannot start a thread do not share one row. The last
    # such token is the error the server answered with: a server exception
    # ends with the error name, and the `(version 26.9.1.1)` that can follow
    # it is lower case and does not match.
    errors = re.findall(r"\(([A-Z][A-Z_0-9]+)\)", rejected)
    if errors:
        return f"{name}, {errors[-1]}"
    return name


def collect_stacktrace_dumps(output_folder: Path) -> None:
    # stdout keeps only a trimmed preview of the server stacktrace dumps;
    # the full dumps are written to the working directory.
    for stacktrace_log in ("sql_stacktraces.log", "c_stacktraces.log"):
        path = Path.cwd() / stacktrace_log
        if path.exists():
            # Not rename: source and destination are different mounts.
            shutil.move(path, output_folder / stacktrace_log)


def run_stress_test(args: argparse.Namespace) -> None:
    call_with_retry(make_query_command("SELECT 1"), timeout=0.5, retry_count=20)

    # Create the random disruptor unless disabled or in upgrade check mode
    # (upgrade check mode should not have random kills as it may interfere with
    # the upgrade process itself)
    # Note: the disruptor is started inside run_func_test after the smoke check completes
    disruptor = None
    if not args.no_random_disruptor and not args.upgrade_check:
        disruptor = RandomDisruptor(interval=3.0)

    try:
        run_func_test(
            args.test_cmd,
            args.output_folder,
            args.num_parallel,
            args.skip_func_tests,
            args.global_time_limit,
            args.upgrade_check,
            args.encrypted_storage,
            disruptor,
        )
    finally:
        # Stop the disruptor when tests are done
        if disruptor is not None:
            disruptor.stop()

    logging.info("All processes finished")

    logging.info("Compressing stress logs")
    compress_stress_logs(args.output_folder, "stress_test_run_")
    logging.info("Logs compressed")

    if args.hung_check:
        server_died = False
        try:
            have_long_running_queries = prepare_for_hung_check(
                args.drop_databases, args.num_parallel
            )
        except ServerDied:
            server_died = True
            status_message = "Server died\tFAIL\t\\N\t\n"
            with open(
                args.output_folder / "test_results.tsv", "w+", encoding="utf-8"
            ) as results:
                results.write(status_message)
        except Exception as ex:
            have_long_running_queries = True
            logging.error("Failed to prepare for hung check: %s", str(ex))

        if not server_died:
            logging.info("Checking if some queries hung")
            cmd = " ".join(
                [
                    args.test_cmd,
                    # Do not track memory allocations up to 1Gi,
                    # this will allow to ignore server memory limit (max_server_memory_usage) for this query.
                    #
                    # NOTE: memory_profiler_step should be also adjusted, because:
                    #
                    #     untracked_memory_limit = min(settings.max_untracked_memory, settings.memory_profiler_step)
                    "--client-option",
                    "max_untracked_memory=1Gi",
                    "max_memory_usage_for_user=0",
                    "memory_profiler_step=1Gi",
                    "ast_fuzzer_runs=0",
                    # Use system database to avoid CREATE/DROP DATABASE queries
                    "--database=system",
                    "--hung-check",
                    "--capture-client-stacktrace",
                    "--report-logs-stats",
                    "00001_select_1",
                ]
            )
            hung_check_log = args.output_folder / "hung_check.log"  # type: Path
            with Popen(["/usr/bin/tee", hung_check_log], stdin=PIPE) as tee:
                try:
                    # Own session, so that on timeout the whole process
                    # tree can be killed at once; otherwise survivors keep
                    # appending to the dumps while they are collected.
                    with Popen(
                        cmd,
                        shell=True,
                        stdout=tee.stdin,
                        stderr=STDOUT,
                        start_new_session=True,
                    ) as hung_check:
                        try:
                            res = hung_check.wait(timeout=600)
                        except subprocess.TimeoutExpired:
                            os.killpg(hung_check.pid, signal.SIGKILL)
                            # The test runner starts each test in its own
                            # session, out of reach of the killpg above,
                            # but records the pgid in a file for exactly
                            # this situation. The test command may carry
                            # options (e.g. in the upgrade check), while
                            # cleanup needs only the executable.
                            test_runner = shlex.split(args.test_cmd)[0]
                            call([test_runner, "--cleanup"], timeout=60)
                            raise
                finally:
                    if tee.stdin is not None:
                        tee.stdin.close()
                    try:
                        # EOF on the pipe means every process that
                        # inherited it as stdout/stderr has exited: the
                        # barrier that keeps the collection of the dumps
                        # from racing a live writer.
                        tee.wait(timeout=60)
                    except subprocess.TimeoutExpired:
                        # A writer survived both kills, e.g. a process
                        # in uninterruptible sleep dies only once its
                        # kernel wait completes. Give up on the barrier:
                        # a dump with a torn tail beats losing it to the
                        # job timeout.
                        logging.warning(
                            "Some hung check process survived the kill"
                        )
                        tee.kill()
            if res != 0 and have_long_running_queries:
                logging.info("Hung check failed with exit code %d", res)

                # Embed part of the hung-check output in test_results.tsv so the
                # verdict and the processlist are visible in CIDB. The whole log
                # is also a CI artifact (process_results in stress_job.py).
                info_field = ""
                try:
                    # Escape so NUL, tab, and newline survive the TSV encoding,
                    # matching the decoder in read_test_results().
                    info_field = escape_tsv_info(build_hung_check_info(hung_check_log))
                except OSError as ex:
                    logging.warning(
                        "Failed to read hung_check.log to embed in"
                        " test_results.tsv: %s",
                        ex,
                    )

                hung_check_status = (
                    f"{hung_check_failure_name(hung_check_log)}\tFAIL\t\\N\t"
                    f"{info_field}\n"
                )
                with open(
                    args.output_folder / "test_results.tsv", "w+", encoding="utf-8"
                ) as results:
                    results.write(hung_check_status)
                # Keep hung_check.log on disk so the CI artifact upload picks
                # it up. Without it, deadlock investigations have no evidence
                # to work with — see ClickHouse/ClickHouse#100941.
            else:
                logging.info("No queries hung")

    logging.info("Stress test finished")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    args = parse_args()

    if args.drop_databases and not args.hung_check:
        raise argparse.ArgumentTypeError(
            "--drop-databases only used in hung check (--hung-check)"
        )

    try:
        run_stress_test(args)
    finally:
        # Any exit path can leave dumps behind: the upgrade check runs
        # without the hung check, and the test run can raise before the
        # hung check is reached.
        collect_stacktrace_dumps(args.output_folder)


if __name__ == "__main__":
    main()
