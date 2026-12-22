"""Deterministic selection smoke; live monitoring is opt-in and CI-only."""

import argparse
import json
import os
import re
import subprocess
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import patch

from ci.jobs.scripts.coverage_selection import (
    attach_bracket_owners,
    build_bracket_owners_query,
    build_bracket_spans_query,
    build_candidate_query,
    build_covered_tests_queries,
    canonical_coverage_paths,
    find_brackets,
    load_snapshots,
    protect_selection,
    rank_candidates,
    validate_snapshots,
)
from ci.jobs.scripts.find_tests import GitHubUnavailableError, Targeting
from ci.jobs.scripts.test_selection_manifest import selection_manifest
from ci.jobs.scripts.test_selection_config import (
    INTEGRATION_SELECTION_CONFIG,
    SELECTION_CONFIG,
)

FIXTURE_TIME = "2026-09-04 03:00:00"
FIXTURE_DIFF = """--- a/src/Interpreters/Fixture.cpp
+++ b/src/Interpreters/Fixture.cpp
@@ -10,3 +10,3 @@
-old
+new
 context
 context
"""

FIXTURE_CHANGE_DIFF = {
    "head_sha": "head",
    "base_sha": "base",
    "merge_base_sha": "merge-base",
    "diff": FIXTURE_DIFF,
}


def fixture_snapshots():
    return [
        {
            "check_start_time": FIXTURE_TIME,
            "check_name": f"Stateless tests (amd_llvm_coverage_per_test, per_test_coverage, {shard}/8)",
            "exported_tests": 200,
        }
        for shard in range(1, 9)
    ]


def fixture_region(path="src/Interpreters/Fixture.cpp", tests=None):
    tests = tests or [("00001_select_1.sql", 86)]
    return {
        "file": path,
        "line_start": 10,
        "line_end": 10,
        "region_owners": len(tests),
        "observations": [
            [test, FIXTURE_TIME, fixture_snapshots()[0]["check_name"], entry_count]
            for test, entry_count in tests
        ],
    }


class FixtureCIDB:
    def __init__(self, path):
        self.path = path
        self.queries = []

    def query(self, query, **kwargs):
        self.queries.append(query)
        if "from checks\n" in query:
            return ""
        if "SELECT DISTINCT check_start_time" in query:
            return json.dumps({"check_start_time": FIXTURE_TIME})
        if "AS exported_tests" in query:
            return "\n".join(map(json.dumps, fixture_snapshots()))
        if "LIMIT 1 FORMAT JSONEachRow" in query:
            return json.dumps({"file": self.path, "line_start": 10, "line_end": 10})
        if "WITH per_run_region_test" not in query:
            raise AssertionError(f"Unexpected selection query: {query}")
        # Model the stored-path predicate, so a regression to dotted-only SQL
        # loses the current fixture rather than passing a canned response.
        if repr(self.path) not in query:
            return ""
        return json.dumps(fixture_region(self.path))


class SelectionSmoke(unittest.TestCase):
    def test_deleted_and_renamed_source_uses_coverage_coordinates(self):
        diff = """--- a/src/old.cpp
+++ b/src/new.cpp
@@ -10,1 +10,1 @@
-old
+new
--- a/src/deleted.cpp
+++ /dev/null
@@ -20,1 +0,0 @@
-deleted
"""
        self.assertEqual(
            Targeting._parse_diff_lines(diff),
            [("src/deleted.cpp", 20), ("src/old.cpp", 10), ("src/old.cpp", 11)],
        )
        self.assertEqual(
            Targeting._parse_diff_hunk_ranges(diff),
            {"src/old.cpp": [(10, 10)], "src/deleted.cpp": [(20, 20)]},
        )

    def test_ci_diff_is_the_stored_change_diff(self):
        # The merge queue reads it too: there the Config Workflow stores the diff of
        # the linked PR, because the merge group commit is not the PR head.
        for event in (
            {"pr_number": 1, "is_merge_queue_event": False, "sha": "head"},
            {
                "pr_number": 0,
                "linked_pr_number": 1,
                "is_merge_queue_event": True,
                "sha": "merge-group",
            },
        ):
            with self.subTest(event=event):
                target = Targeting(
                    SimpleNamespace(
                        job_name="Stateless tests",
                        is_local_run=False,
                        get_change_diff=lambda: FIXTURE_CHANGE_DIFF,
                        **event,
                    )
                )
                self.assertEqual(target.pr_number, 1)
                with patch("requests.get") as get:
                    self.assertEqual(target.get_diff_text(), FIXTURE_DIFF)
                get.assert_not_called()
                self.assertEqual(target.selection_diagnostics["diff_base_sha"], "base")

    def test_missing_change_diff_is_github_unavailable(self):
        target = Targeting(
            SimpleNamespace(
                job_name="Stateless tests",
                pr_number=1,
                is_local_run=False,
                is_merge_queue_event=False,
                sha="head",
                get_change_diff=lambda: None,
            )
        )
        with self.assertRaises(GitHubUnavailableError):
            target.get_diff_text()

    def test_cutoff_is_pinned_per_attempt(self):
        def target(**kwargs):
            return Targeting(
                SimpleNamespace(
                    job_name="Stateless tests",
                    pr_number=1,
                    repo_name="ClickHouse/ClickHouse",
                    is_local_run=False,
                    run_id=7,
                    **{"is_merge_queue_event": False, **kwargs},
                )
            )

        # 2026-09-05 00:00:00 UTC, resolved once by the config job.
        first = target(run_attempt=1, workflow_start_time=1788566400.0)
        with patch("requests.get") as get:
            self.assertEqual(first.selection_cutoff(), "2026-09-05 00:00:00")
        get.assert_not_called()

        rerun = target(run_attempt=2, workflow_start_time=1788566400.0)
        response = SimpleNamespace(
            raise_for_status=lambda: None,
            json=lambda: {"run_started_at": "2026-09-06T10:20:30Z"},
        )
        with patch("requests.get", return_value=response) as get:
            self.assertEqual(rerun.selection_cutoff(), "2026-09-06 10:20:30")
        self.assertTrue(get.call_args.args[0].endswith("/actions/runs/7/attempts/2"))

        # The merge queue keeps the workflow start on reruns: a rerun of only the failed
        # batch of the targeted integration check must get the same partition.
        queue_rerun = target(
            run_attempt=2, workflow_start_time=1788566400.0, is_merge_queue_event=True
        )
        with patch("requests.get") as get:
            self.assertEqual(queue_rerun.selection_cutoff(), "2026-09-05 00:00:00")
        get.assert_not_called()

        # Both the failures and the coverage snapshots are read up to the cutoff.
        first._cidb = FixtureCIDB("src/Interpreters/Fixture.cpp")
        first._test_exists = lambda test: True
        first.get_previously_failed_tests()
        first.coverage_snapshots()
        failed_query, times_query, health_query = first._cidb.queries
        self.assertIn("check_start_time < toDateTime('2026-09-05 00:00:00', 'UTC')", failed_query)
        self.assertNotIn("now()", failed_query)
        self.assertIn("toDateTime('2026-09-04 23:00:00', 'UTC')", times_query)
        self.assertIn(f"toDateTime('{FIXTURE_TIME}', 'UTC')", health_query)

    def test_merge_queue_manifest_without_coverage_lines(self):
        # A CI-only diff in the merge queue runs neither the failed-tests query
        # nor the coverage snapshots, yet the manifest still needs the cutoff.
        info = SimpleNamespace(
            job_name="Stateless tests",
            pr_number=1,
            repo_name="ClickHouse/ClickHouse",
            is_local_run=False,
            is_merge_queue_event=True,
            run_attempt=1,
            run_id=7,
            workflow_start_time=1788566400.0,
            sha="merge-group",
            get_kv_data=lambda: {
                "merge_queue_master_tests": {"tests": {}, "commits": [], "base": "", "lookback_bound": False}
            },
            get_change_diff=lambda: {
                **FIXTURE_CHANGE_DIFF,
                "diff": "--- a/ci/jobs/fixture.py\n+++ b/ci/jobs/fixture.py\n@@ -1 +1 @@\n-old\n+new\n",
            },
        )
        target = Targeting(info)
        tests, _ = target.get_all_relevant_tests_with_info(include_changed_tests=False)
        self.assertEqual(tests, [])
        manifest = selection_manifest(target.selection_diagnostics, info)
        self.assertEqual(manifest["cutoff"], "2026-09-05 00:00:00")

    def test_production_path_contract(self):
        for path in canonical_coverage_paths("src/Interpreters/Fixture.cpp"):
            with self.subTest(path=path):
                target = Targeting(
                    SimpleNamespace(
                        job_name="Stateless tests",
                        pr_number=1,
                        is_merge_queue_event=False,
                        is_local_run=True,
                    )
                )
                target._cidb = FixtureCIDB(path)
                target._coverage_snapshots = fixture_snapshots()
                target._diff_text = FIXTURE_DIFF
                with patch.object(
                    target, "get_previously_failed_tests", return_value=[]
                ), patch.object(
                    target,
                    "get_changed_or_new_tests_with_info",
                    return_value=([], None),
                ):
                    tests, _ = target.get_all_relevant_tests_with_info()
                self.assertEqual(tests, ["00001_select_1."])
                self.assertEqual(
                    target.selection_diagnostics["selected"][0]["source"],
                    "primary_coverage",
                )
                self.assertEqual(target.selection_diagnostics["canary"]["status"], "OK")
                self.assertTrue(
                    all("keyword" not in query for query in target._cidb.queries)
                )

    def test_path_rejection(self):
        for path in (
            "/build/src/a.cpp",
            "../src/a.cpp",
            "src/../a.cpp",
            "C:/src/a.cpp",
            "",
        ):
            with self.assertRaises(ValueError):
                canonical_coverage_paths(path)

    def test_snapshot_health_and_cutoff(self):
        validate_snapshots(fixture_snapshots(), "2026-09-05 00:00:00")
        for snapshots, cutoff in (
            (fixture_snapshots()[:7], "2026-09-05 00:00:00"),
            (fixture_snapshots(), "2026-09-09 00:00:00"),
            (fixture_snapshots(), "2026-09-03 00:00:00"),
        ):
            with self.assertRaises(ValueError):
                validate_snapshots(snapshots, cutoff)

    def test_snapshots_read_only_needed_exports(self):
        shards = [
            f"Stateless tests (amd_llvm_coverage_per_test, per_test_coverage, {shard}/8)"
            for shard in range(1, 9)
        ]
        # One export per shard per day, the newest one unhealthy for shard 1.
        days = [f"2026-09-{day:02d} 03:00:00" for day in range(1, 11)]
        queries = []

        def query(sql, timeout):
            queries.append(sql)
            if "SELECT DISTINCT check_start_time" in sql:
                return "\n".join(json.dumps({"check_start_time": t}) for t in days)
            rows = [
                {"check_start_time": t, "check_name": name, "exported_tests": 200}
                for t in sorted(days, reverse=True)
                if f"'{t}'" in sql
                for name in shards
                if not (t == days[-1] and name == shards[0])
            ]
            return "\n".join(map(json.dumps, rows))

        snapshots = load_snapshots(query, "2026-09-11 00:00:00")
        # Only the newest healthy export of each shard (`coverage_run_count`).
        self.assertEqual(len(snapshots), 8)
        by_shard = {}
        for row in snapshots:
            by_shard.setdefault(row["check_name"], []).append(row["check_start_time"])
        # Shard 1 falls back to the previous day: its newest export is unhealthy.
        self.assertEqual(by_shard[shards[0]], [days[-2]])
        self.assertEqual(by_shard[shards[1]], [days[-1]])
        # The oldest days are never read.
        self.assertTrue(all(f"'{days[0]}'" not in sql for sql in queries[1:]))
        self.assertTrue(all("use_query_cache = 1" in sql for sql in queries))
        validate_snapshots(snapshots, "2026-09-11 00:00:00")

    def test_cidb_timeout_is_distinguishable(self):
        # The targeted job skips instead of failing only on this exception.
        import requests

        from ci.praktika.cidb import CIDB, CIDBTimeoutError

        cidb = CIDB(url="http://cidb.invalid", user="", passwd="")
        with patch("requests.post", side_effect=requests.exceptions.ReadTimeout("slow")):
            with self.assertRaises(CIDBTimeoutError):
                cidb.query("SELECT 1", retries=1)
        with patch("requests.post", side_effect=requests.exceptions.ConnectionError("down")):
            with self.assertRaises(RuntimeError) as error:
                cidb.query("SELECT 1", retries=1)
            self.assertNotIsInstance(error.exception, CIDBTimeoutError)

    def test_failing_canary_propagates(self):
        target = Targeting(SimpleNamespace(job_name="Stateless tests"))
        target._coverage_snapshots = fixture_snapshots()
        target._cidb = FixtureCIDB("/build/src/Interpreters/Fixture.cpp")
        with self.assertRaises(ValueError):
            target.check_coverage_canary()

    def test_entry_count_does_not_demote_strong_coverage(self):
        # PR #117331 exposed the old global tier: entry count 86 must not
        # move stronger narrow evidence behind low-count infrastructure hits.
        strong = fixture_region(tests=[("relevant", 86)])
        weak = fixture_region(tests=[("weak", 1)])
        weak.update({"line_start": 11, "line_end": 20})
        candidates = rank_candidates(
            [strong, weak],
            [(strong["file"], 10)],
            {strong["file"]: [(10, 20)]},
            fixture_snapshots(),
        )
        self.assertEqual(candidates[0]["test"], "relevant")

    def test_observations_do_not_multiply_score(self):
        region = fixture_region()
        changed = [(region["file"], 10)]
        initial = rank_candidates([region], changed, {}, fixture_snapshots())[0][
            "score"
        ]
        region["observations"].append(
            [
                "00001_select_1.sql",
                FIXTURE_TIME,
                fixture_snapshots()[1]["check_name"],
                254,
            ]
        )
        self.assertEqual(
            rank_candidates([region], changed, {}, fixture_snapshots())[0]["score"],
            initial,
        )

    def test_out_of_snapshot_row_rejected(self):
        region = fixture_region()
        region["observations"][0][1] = "2026-09-06 00:00:00"
        with self.assertRaises(ValueError):
            rank_candidates([region], [(region["file"], 10)], {}, fixture_snapshots())

    def test_protected_order_and_overflow(self):
        candidates = [
            {
                "test": "coverage",
                "score": 1,
                "features": [],
                "source": "primary_coverage",
            }
        ]
        config = replace(SELECTION_CONFIG, max_selected_tests_temporary=2)
        result = protect_selection(
            ["changed"], ["failed", "changed"], candidates, str, config
        )
        self.assertEqual([r["test"] for r in result["selected"]], ["changed", "failed"])
        self.assertEqual(
            result["selected"][0]["sources"], ["changed", "previously_failed"]
        )
        self.assertTrue(result["ceiling_truncated"])
        result = protect_selection(["a", "b", "c"], [], candidates, str, config)
        self.assertEqual(result["mandatory_overflow"], 1)
        self.assertEqual(result["selected_count"], 3)

    def test_master_uncovered_tests_are_mandatory(self):
        candidates = [
            {
                "test": "coverage",
                "score": 1,
                "features": [],
                "source": "primary_coverage",
            }
        ]
        config = replace(SELECTION_CONFIG, max_selected_tests_temporary=2)
        result = protect_selection(
            ["changed"], [], candidates, str, config, master_uncovered=["new", "changed"]
        )
        self.assertEqual([r["test"] for r in result["selected"]], ["changed", "new"])
        self.assertEqual(result["selected"][0]["sources"], ["changed", "master_uncovered"])
        self.assertEqual(result["selected"][1]["sources"], ["master_uncovered"])
        self.assertTrue(result["ceiling_truncated"])

    def test_master_tests_with_coverage_of_current_version_are_left_to_coverage_selection(self):
        # Shard 1 ran on `c2`, shard 2 on `c4`; commits are newest first.
        def c(n):
            return f"c{n}".ljust(Targeting.MERGE_QUEUE_COMMIT_PREFIX, "0")

        shard = "Stateless tests (amd_llvm_coverage_per_test, per_test_coverage, {}/8)"
        snapshots = [
            {"check_start_time": "2026-12-04 04:00:00", "check_name": shard.format(1), "exported_tests": 200},
            {"check_start_time": "2026-12-03 04:00:00", "check_name": shard.format(2), "exported_tests": 200},
        ]
        revisions = {
            snapshots[0]["check_start_time"]: c(2) + "0" * 28,
            snapshots[1]["check_start_time"]: c(4) + "0" * 28,
        }
        recorded = {
            # Recorded by the shard that ran on `c2`, and it changed in `c3`: covered.
            "00001_covered.sql": snapshots[0],
            # Recorded by the shard that ran on `c4`, but it changed in `c3`: the
            # coverage is of its previous version.
            "00002_changed.sql": snapshots[1],
            # Coverage records a rendered `.sql.j2` test as `<name>.gen.sql`.
            "00003_template.gen.sql": snapshots[0],
        }

        class CoveredCIDB:
            def __init__(self):
                self.queries = []

            def query(self, query, **kwargs):
                self.queries.append(query)
                if "FROM checks\n" in query:
                    return "\n".join(
                        json.dumps(
                            {
                                "observed_at": s["check_start_time"],
                                "snapshot_check_name": s["check_name"],
                                "commit_sha": revisions[s["check_start_time"]],
                            }
                        )
                        for s in snapshots
                    )
                return "\n".join(
                    json.dumps(
                        {
                            "observed_at": snapshot["check_start_time"],
                            "check_name": snapshot["check_name"],
                            "test_name": name,
                        }
                    )
                    for name, snapshot in recorded.items()
                    if repr(name) in query
                )

        def target(tests, lookback_bound=False):
            result = Targeting(
                SimpleNamespace(
                    job_name="Stateless tests (amd_release, targeted)",
                    get_kv_data=lambda: {
                        "merge_queue_master_tests": {
                            "tests": tests,
                            "commits": [c(1), c(2), c(3), c(4)],
                            "base": c(5),
                            "lookback_bound": lookback_bound,
                        }
                    },
                )
            )
            result._cidb = CoveredCIDB()
            result._coverage_snapshots = snapshots
            return result

        master_tests = {
            "00001_covered.": c(3),
            "00002_changed.": c(3),
            "00003_template.": c(2),
            "00004_new.": c(1),
        }
        selector = target(master_tests)
        tests, _ = selector.get_master_uncovered_tests_with_info()
        self.assertEqual(tests, ["00002_changed.", "00004_new."])
        revisions_query, covered_query = selector._cidb.queries
        self.assertIn("'00004_new.sh'", covered_query)
        self.assertIn("pull_request_number = 0", revisions_query)
        self.assertIn("test_name = ''", revisions_query)
        # The alias must not replace the column in `WHERE`.
        self.assertNotIn("AS check_name", revisions_query)

        # When the lookback bounds the window, the newest export of every shard
        # must have run inside it, or older tests may be missing from coverage.
        revisions[snapshots[1]["check_start_time"]] = c(9) + "0" * 28
        with self.assertRaises(ValueError):
            target(master_tests, lookback_bound=True).get_master_uncovered_tests_with_info()
        # Bounded by the PR CI instead, older revisions are fine.
        tests, _ = target(master_tests).get_master_uncovered_tests_with_info()
        self.assertEqual(tests, ["00002_changed.", "00004_new."])
        # The check holds even when no test changed inside the window: the export
        # must still account for the history before it.
        with self.assertRaises(ValueError):
            target({}, lookback_bound=True).get_master_uncovered_tests_with_info()
        # An export of the commit the window starts after accounts for it.
        revisions[snapshots[1]["check_start_time"]] = c(5) + "0" * 28
        tests, _ = target(master_tests, lookback_bound=True).get_master_uncovered_tests_with_info()
        self.assertEqual(tests, ["00002_changed.", "00004_new."])
        # An export whose job is unknown accounts for nothing.
        revisions[snapshots[1]["check_start_time"]] = ""
        with self.assertRaises(ValueError):
            target(master_tests, lookback_bound=True).get_master_uncovered_tests_with_info()

        # Nothing changed on master: no queries.
        selector = target({})
        self.assertEqual(selector.get_master_uncovered_tests_with_info()[0], [])
        self.assertEqual(selector._cidb.queries, [])

    def test_covered_tests_queries_are_split(self):
        names = [f"{n:05}_{'x' * 40}" for n in range(1000)]
        config = replace(SELECTION_CONFIG, coverage_query_max_bytes=8 * 1024)
        queries = build_covered_tests_queries(names, fixture_snapshots(), config)
        self.assertGreater(len(queries), 1)
        for query in queries:
            self.assertLessEqual(len(query.encode()), config.coverage_query_max_bytes)
        for name in names:
            self.assertEqual(sum(f"'{name}.sql'" in q for q in queries), 1)

    def test_merge_queue_master_tests_window(self):
        # `master` adds tests before the PR head, after it but long enough ago
        # for coverage to know them, and after it recently; only the last ones count.
        now = datetime(2026, 12, 4, 13, 0, tzinfo=timezone.utc)
        cwd = os.getcwd()
        with tempfile.TemporaryDirectory(dir="ci/tmp" if Path("ci/tmp").is_dir() else None) as repo:

            def git(*args, hours_ago=0):
                date = (now - timedelta(hours=hours_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")
                env = {
                    **os.environ,
                    "GIT_AUTHOR_DATE": date,
                    "GIT_COMMITTER_DATE": date,
                    "GIT_AUTHOR_NAME": "t",
                    "GIT_AUTHOR_EMAIL": "t@t",
                    "GIT_COMMITTER_NAME": "t",
                    "GIT_COMMITTER_EMAIL": "t@t",
                    "GIT_CONFIG_GLOBAL": os.devnull,
                    "GIT_CONFIG_NOSYSTEM": "1",
                }
                return subprocess.run(
                    ["git", *args], cwd=repo, env=env, check=True, capture_output=True, text=True
                ).stdout.strip()

            def commit(files, hours_ago):
                for name in files:
                    path = Path(repo) / "tests/queries/0_stateless" / name
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(f"{name} {hours_ago}\n")
                git("add", "-A")
                git("commit", "-q", "-m", f"{files}", hours_ago=hours_ago)

            git("init", "-q", "-b", "master")
            commit(["00001_old.sql", "00001_old.reference"], 300)
            git("checkout", "-q", "-b", "pr")
            commit(["00002_pr.sql", "00002_pr.reference"], 200)
            git("checkout", "-q", "master")
            commit(["00001_old.reference"], 250)
            commit(["00003_covered.sql", "00003_covered.reference"], 100)
            commit(["00005_fixture.sh", "00005_fixture.reference", "00005_fixture.tsv"], 99)
            commit(["00004_new.sql", "00004_new.reference", "00001_old.reference"], 3)
            # Deleting a fixture changes the test that reads it.
            (Path(repo) / "tests/queries/0_stateless/00005_fixture.tsv").unlink()
            git("add", "-A")
            git("commit", "-q", "-m", "delete fixture", hours_ago=2)
            previous = git("rev-parse", "HEAD~1")[: Targeting.MERGE_QUEUE_COMMIT_PREFIX]
            last = git("rev-parse", "HEAD")[: Targeting.MERGE_QUEUE_COMMIT_PREFIX]
            git("checkout", "-q", "-b", "queue")
            git("merge", "-q", "--no-ff", "-m", "queue", "pr", hours_ago=1)
            os.chdir(repo)
            try:
                tests = Targeting.get_merge_queue_master_tests(now=now)
            finally:
                os.chdir(cwd)
        self.assertEqual(
            tests["tests"],
            {"00001_old.": previous, "00004_new.": previous, "00005_fixture.": last},
        )
        # The queue base is the newest commit of `master`; the merge-queue commit is not in the range.
        self.assertEqual(tests["commits"], [last, previous])
        self.assertTrue(tests["lookback_bound"])

    def test_owning_test_modules(self):
        # A change to a package-local fixture selects the package's modules.
        self.assertEqual(
            Targeting.owning_test_modules(
                ["tests/integration/test_database_disk/configs/database_disk.xml"]
            ),
            ["test_database_disk/test.py"],
        )
        self.assertEqual(
            Targeting.owning_test_modules(["tests/integration/test_database_disk/test.py"]),
            [],
        )

    def test_selection_pattern_selects_only_its_own_test(self):
        """A selected test's selector must select that test's file and no other.

        `TestSuite.get_selected_tests` in `tests/clickhouse-test` searches each
        positional selector as a regex against the suite file name including its
        extension, which is what this mirrors.
        """
        suite = [
            "01655_plan_optimizations.sh",
            "01655_plan_optimizations_merge_filters.sql",
            "00172_hits_joins.sql.j2",
            "00029_test_zookeeper_optimize_exception.sh",
            # The suite has dotted test names, so a name may also be the prefix
            # of a dotted sibling rather than of an underscored one.
            "03033_dist_settings.sql",
            "03033_dist_settings.optimize_in.sql",
        ]
        selected = lambda pattern: {f for f in suite if re.search(pattern, f)}

        self.assertEqual(
            Targeting.selection_pattern("01655_plan_optimizations."),
            r"^01655_plan_optimizations(?:\.sql\.j2|\.sql|\.sh|\.py|\.expect)$",
        )
        # Controls: both looser selectors this replaces select a second test.
        self.assertIn(
            "01655_plan_optimizations_merge_filters.sql",
            selected("01655_plan_optimizations."),
        )
        self.assertIn(
            "03033_dist_settings.optimize_in.sql", selected(r"^03033_dist_settings\.")
        )

        for test, expected in (
            ("01655_plan_optimizations.", "01655_plan_optimizations.sh"),
            ("00172_hits_joins.", "00172_hits_joins.sql.j2"),
            # `clickhouse-test` reports a rendered template as `<name>.gen`.
            ("00172_hits_joins.gen", "00172_hits_joins.sql.j2"),
            (
                "00029_test_zookeeper_optimize_exception",
                "00029_test_zookeeper_optimize_exception.sh",
            ),
            ("03033_dist_settings.", "03033_dist_settings.sql"),
            ("03033_dist_settings.optimize_in.", "03033_dist_settings.optimize_in.sql"),
        ):
            with self.subTest(test=test):
                pattern = Targeting.selection_pattern(test)
                self.assertEqual(selected(pattern), {expected})

    def test_brackets_pair_nearest_regions_around_uncovered_hunks(self):
        config = INTEGRATION_SELECTION_CONFIG
        first, second = (FIXTURE_TIME, "shard 1"), ("2026-09-03 03:00:00", "shard 1")

        def span(start, end, snapshot=first, path="src/a.cpp"):
            return {
                "canonical_file": path,
                "line_start": start,
                "line_end": end,
                "observed_at": snapshot[0],
                "check_name": snapshot[1],
            }

        spans = [
            span(300, 300),
            span(344, 345, path="./src/a.cpp"),
            span(403, 404),
            span(500, 500),
            # The same code 7 lines lower in an older commit: never paired with `first`.
            span(351, 352, second),
            span(410, 411, second),
        ]
        hunks = {
            # Straight-line code between two regions.
            "src/a.cpp": [(383, 388), (499, 501), (430, 436)],
            "src/b.cpp": [(10, 12)],
        }
        brackets = find_brackets(hunks, spans, config)
        # (499, 501) overlaps a region and is scored as usual; (430, 436) has nothing
        # after it within the gap; `src/b.cpp` has no regions. Each snapshot pairs its
        # own regions, and every pair keeps its own width.
        self.assertEqual(
            [(b["before"], b["after"], b["width"], b["snapshots"], b["hunks"]) for b in brackets],
            [
                (("src/a.cpp", 344, 345), ("src/a.cpp", 403, 404), 59, [first], ["src/a.cpp:383-388"]),
                (("src/a.cpp", 351, 352), ("src/a.cpp", 410, 411), 59, [second], ["src/a.cpp:383-388"]),
            ],
        )
        self.assertEqual(find_brackets(hunks, spans, replace(config, bracket_gap_lines=10)), [])

        query = build_bracket_spans_query(hunks, fixture_snapshots(), config)
        self.assertIn("file IN ('src/a.cpp', './src/a.cpp')", query)
        self.assertIn("line_end >= 343 AND line_start <= 428", query)
        self.assertNotIn("AS check_start_time", query)
        query = build_bracket_owners_query(brackets, fixture_snapshots(), config)
        self.assertIn("(line_start, line_end) IN ((344, 345), (351, 352), (403, 404), (410, 411))", query)
        self.assertNotIn("AS check_start_time", query)

        def row(start, end, snapshot, owners):
            return {
                "canonical_file": "src/a.cpp",
                "line_start": start,
                "line_end": end,
                "observed_at": snapshot[0],
                "check_name": snapshot[1],
                "owners": owners,
            }

        attach_bracket_owners(
            brackets,
            [
                row(344, 345, first, ["test_x/test.py", "test_y/test.py"]),
                row(403, 404, first, ["test_y/test.py", "test_z/test.py"]),
                row(351, 352, second, ["test_w/test.py", "test_z/test.py"]),
                row(410, 411, second, ["test_w/test.py"]),
                # Not a pair of `second`: its regions are ignored in that snapshot.
                row(344, 345, second, ["test_z/test.py"]),
            ],
        )
        # Only a run that reached both regions ran the code between them: `test_z` owns
        # the right region in `first` and the left one in `second`, but not both in one.
        self.assertEqual([b["owners"] for b in brackets], [["test_y/test.py"], ["test_w/test.py"]])

    def test_bracket_is_one_piece_of_evidence(self):
        config = INTEGRATION_SELECTION_CONFIG
        snapshot = (FIXTURE_TIME, "shard 1")

        def span(start):
            return {
                "canonical_file": "src/a.cpp",
                "line_start": start,
                "line_end": start,
                "observed_at": snapshot[0],
                "check_name": snapshot[1],
            }

        def owners(start, tests):
            return {**span(start), "owners": tests}

        # Two hunks between the same regions do not count twice.
        split = find_brackets({"src/a.cpp": [(110, 112), (130, 132)]}, [span(100), span(150)], config)
        self.assertEqual([b["hunks"] for b in split], [["src/a.cpp:110-112", "src/a.cpp:130-132"]])
        attach_bracket_owners(split, [owners(100, ["test_a/test.py"]), owners(150, ["test_a/test.py"])])
        whole = find_brackets({"src/a.cpp": [(110, 132)]}, [span(100), span(150)], config)
        attach_bracket_owners(whole, [owners(100, ["test_a/test.py"]), owners(150, ["test_a/test.py"])])
        score = lambda brackets: rank_candidates([], [], {}, fixture_snapshots(), config, brackets=brackets)[0]["score"]
        self.assertEqual(score(split), score(whole))

        # A test owning only a wide pair does not inherit the width of a narrow one.
        narrow = find_brackets({"src/a.cpp": [(110, 112)]}, [span(100), span(120)], config)
        wide = find_brackets({"src/a.cpp": [(110, 112)]}, [span(80), span(150)], config)
        attach_bracket_owners(narrow, [owners(100, ["test_narrow/test.py"]), owners(120, ["test_narrow/test.py"])])
        attach_bracket_owners(wide, [owners(80, ["test_wide/test.py"]), owners(150, ["test_wide/test.py"])])
        scores = {c["test"]: c["score"] for c in rank_candidates([], [], {}, fixture_snapshots(), config, brackets=narrow + wide)}
        self.assertGreater(scores["test_narrow/test.py"], scores["test_wide/test.py"])

    def test_brackets_rank_after_precise_coverage(self):
        config = INTEGRATION_SELECTION_CONFIG
        region = fixture_region(tests=[("test_precise/test.py", 1)])
        bracket = {
            "file": region["file"],
            "before": (region["file"], 20, 21),
            "after": (region["file"], 40, 40),
            "width": 20,
            "snapshots": [(FIXTURE_TIME, "shard 1")],
            "hunks": [f"{region['file']}:30-35"],
            "owners": ["test_bracket/test.py", "test_precise/test.py"],
        }
        candidates = rank_candidates(
            [region], [(region["file"], 10), (region["file"], 30)], {}, fixture_snapshots(), config, brackets=[bracket]
        )
        self.assertEqual([c["test"] for c in candidates], ["test_precise/test.py", "test_bracket/test.py"])
        self.assertEqual(candidates[1]["admission_reason"], "bracketed_hunk_coverage")
        self.assertEqual(candidates[1]["features"][0]["region"], f"{region['file']}:21-40")
        self.assertEqual(
            candidates[1]["features"][0]["bracket_regions"],
            [f"{region['file']}:20-21", f"{region['file']}:40-40"],
        )
        # A bracket owned by too many tests is as broad as an unselective region.
        bracket["owners"] = [f"test_{i}/test.py" for i in range(config.max_precise_region_owners + 1)]
        self.assertEqual(
            [c["test"] for c in rank_candidates([], [], {}, fixture_snapshots(), config, brackets=[bracket])], []
        )

    def test_query_keeps_file_pruning_and_separate_hunks(self):
        query = build_candidate_query(
            [("src/a.cpp", 10), ("src/a.cpp", 100)], {}, fixture_snapshots()
        )
        self.assertIn("file IN ('src/a.cpp', './src/a.cpp')", query)
        self.assertIn("line_end >= 10 AND line_start <= 10", query)
        self.assertNotIn("line_end >= 10 AND line_start <= 100", query)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true")
    parser.add_argument(
        "--url", help="Explicit read-only coverage endpoint for operational smoke"
    )
    args = parser.parse_args()
    if args.live:
        from ci.praktika.cidb import CIDB
        from ci.praktika.info import Info

        target = Targeting(Info())
        target.job_type = Targeting.STATELESS_JOB_TYPE
        if args.url:
            target._cidb = CIDB(args.url)
        try:
            target.check_coverage_canary()
        finally:
            print(json.dumps(target.selection_diagnostics, indent=2))
    else:
        suite = unittest.defaultTestLoader.loadTestsFromTestCase(SelectionSmoke)
        if not unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful():
            raise SystemExit(1)


if __name__ == "__main__":
    main()
