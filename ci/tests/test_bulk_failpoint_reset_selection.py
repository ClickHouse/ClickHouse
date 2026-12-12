import re
import runpy
import shutil
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))
sys.path.insert(0, str(REPO_ROOT / "ci"))  # Job definitions import `praktika` from `ci/`.

from ci.defs.job_configs import JobConfigs
from ci.jobs.check_style import check_failpoints_are_disabled

TESTS = REPO_ROOT / "tests"
RUNNER = TESTS / "clickhouse-test"
EXCLUSIONS = TESTS / "server-bulk-failpoint-reset-tests.txt"
STATELESS = TESTS / "queries" / "0_stateless"
RESET_TESTS = (
    "05223_system_disable_all_fault_injection_points.sql",
    "05224_system_disable_all_fault_injection_points_access.sh",
    "05225_system_disable_all_fault_injection_points_wakes_paused.sh",
)
CONTROL = "00001_select_1.sql"
RESET = "SYSTEM DISABLE ALL FAILPOINTS"


def load_suite(monkeypatch, runner, queries, scratch, names, flags):
    selectors = [f"^{re.escape(name)}$" for name in names]
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(runner),
            "--binary",
            sys.executable,
            "--queries",
            str(queries),
            "--tmp",
            str(scratch),
            *flags,
            *selectors,
        ],
    )
    module = runpy.run_path(str(runner))
    parse_args = module["parse_args"]
    args = parse_args()
    # The runner normally sets this in its entry point before loading suites.
    parse_args.__globals__["args"] = args
    suite = module["TestSuite"].read_test_suite(args, "0_stateless")
    assert suite.explicit_test_selectors_matched == set(selectors)
    return suite


@pytest.mark.parametrize(
    "flags",
    [(), ("--stress-tests",), ("--stress-tests", "--upgrade-check")],
    ids=["ordinary", "stress", "pre-upgrade"],
)
@pytest.mark.parametrize("explicit", [False, True], ids=["unfiltered", "explicit"])
def test_bulk_reset_selection(monkeypatch, tmp_path, flags, explicit):
    names = (*RESET_TESTS, CONTROL)
    # Stage the original files so unfiltered discovery can run without rendering unrelated templates.
    checkout = "previous_release" if "--upgrade-check" in flags else "current"
    queries = tmp_path / checkout / "tests" / "queries"
    suite_dir = queries / "0_stateless"
    suite_dir.mkdir(parents=True)
    for name in names:
        shutil.copyfile(STATELESS / name, suite_dir / name)

    runner = RUNNER
    if "--upgrade-check" in flags:
        # Upgrade reads a separate release checkout with the current runner symlinked into the job directory.
        runner = tmp_path / "clickhouse-test"
        runner.symlink_to(RUNNER)

    suite = load_suite(monkeypatch, runner, queries, tmp_path / "run", names if explicit else (), flags)
    assert set(suite.parallel_tests) == {CONTROL}
    assert set(suite.sequential_tests) == (set() if flags else set(RESET_TESTS))


@pytest.mark.parametrize("old_name", RESET_TESTS)
def test_rename_requires_new_exclusion_and_keeps_old_name(monkeypatch, tmp_path, old_name):
    tests = tmp_path / "tests"
    current = tests / "queries" / "0_stateless"
    previous = tmp_path / "previous_release" / "tests" / "queries" / "0_stateless"
    current.mkdir(parents=True)
    previous.mkdir(parents=True)
    runner = tests / RUNNER.name
    exclusions = tests / EXCLUSIONS.name
    shutil.copyfile(RUNNER, runner)
    shutil.copyfile(EXCLUSIONS, exclusions)
    renamed = current / f"99999_renamed_{old_name}"
    shutil.copyfile(STATELESS / old_name, renamed)
    shutil.copyfile(STATELESS / old_name, previous / old_name)
    monkeypatch.chdir(tmp_path)

    assert f"executes `{RESET}`" in check_failpoints_are_disabled([str(renamed)])
    with exclusions.open("a", encoding="utf-8") as file:
        file.write(f"{renamed.name}\n")
    assert not check_failpoints_are_disabled([str(renamed)])

    flags = ("--stress-tests", "--upgrade-check")
    for path in (renamed, previous / old_name):
        suite = load_suite(monkeypatch, runner, path.parent.parent, tmp_path / "run", [path.name], flags)
        assert suite.all_tests == []


@pytest.mark.parametrize(
    ("suffix", "source", "rejected"),
    [
        ("sh", f"$CLICKHOUSE_CLIENT <<'SQL'\n{RESET};\nSQL\n", True),
        ("sh", f"${{CLICKHOUSE_CLIENT}} <<-EOF\n\t{RESET};\n\tEOF\n", True),
        ("sh", f"$CLICKHOUSE_CLIENT -nq '{RESET}'", True),
        ("sh", f"$CLICKHOUSE_CLIENT -n -q '{RESET}'", True),
        ("sh", f"$CLICKHOUSE_CLIENT --multiquery 'SELECT 1; {RESET}'", True),
        ("sh", f'$CLICKHOUSE_CLIENT "{RESET}"', True),
        ("sh", f"$CLICKHOUSE_CLIENT -q \"-- comment\n{RESET}\"", True),
        ("sh", f"$CLICKHOUSE_CLIENT --query='{RESET}'", True),
        ("sh", f"clickhouse-client <<'SQL'\n# comment\n{RESET};\nSQL\n", True),
        ("sh", f"$CLICKHOUSE_CLIENT <<< '{RESET}'", True),
        ("sh", f"""trap '$CLICKHOUSE_CLIENT -q "{RESET}"' EXIT""", True),
        ("sh", f"""trap '${{CLICKHOUSE_CLIENT}} --query "{RESET}" || :' EXIT""", True),
        ("sh", f'''response="$($CLICKHOUSE_CLIENT -q '{RESET}')"''', True),
        ("sh", f'''response="$(printf '%s' "$($CLICKHOUSE_CLIENT -q "{RESET}")")"''', True),
        ("sh", f"""$(
$CLICKHOUSE_CLIENT <<'SQL'
{RESET};
SQL
)""", True),
        ("sh", f'''response="`$CLICKHOUSE_CLIENT -q '{RESET}'`"''', True),
        ("sh", f"{{ $CLICKHOUSE_CLIENT -q '{RESET}'; }}", True),
        ("sh", f"""trap '$CLICKHOUSE_LOCAL -q "{RESET}"' EXIT; $CLICKHOUSE_CLIENT -q 'SELECT 1'""", False),
        ("sh", f"""response="$($CLICKHOUSE_LOCAL -q '{RESET}')"; $CLICKHOUSE_CLIENT -q 'SELECT 1'""", False),
        ("sh", f"{{ $CLICKHOUSE_LOCAL '{RESET}'; $CLICKHOUSE_CLIENT 'SELECT 1'; }}", False),
        ("sh", f"""trap 'echo "$CLICKHOUSE_CLIENT -q {RESET}"' EXIT""", False),
        ("sh", f"""echo 'response="$($CLICKHOUSE_CLIENT -q "{RESET}")"'""", False),
        ("sh", rf'''echo "\$($CLICKHOUSE_CLIENT -q '{RESET}')"''', False),
        ("sh", f"""cat <<'TEXT'
response="$($CLICKHOUSE_CLIENT -q '{RESET}')"
TEXT
""", False),
        ("sh", f"""$CLICKHOUSE_CLIENT --query_id "{RESET}" -q 'SELECT 1'""", False),
        ("sh", f"$CLICKHOUSE_CLIENT -q 'SELECT 1'\n$CLICKHOUSE_LOCAL -q '{RESET}'", False),
        ("sh", f"$CLICKHOUSE_LOCAL <<'SQL'\n{RESET};\nSQL\n$CLICKHOUSE_CLIENT -q 'SELECT 1'", False),
        ("sh", f"$CLICKHOUSE_CLIENT -q 'SELECT 1' && $CLICKHOUSE_LOCAL <<'SQL'\n{RESET};\nSQL\n", False),
        ("sh", f"$CLICKHOUSE_CLIENT <<'SQL' && $CLICKHOUSE_LOCAL -q 'SELECT 1'\n{RESET};\nSQL\n", True),
        ("sh", f"$CLICKHOUSE_CLIENT <<'SERVER' && $CLICKHOUSE_LOCAL <<'LOCAL'\nSELECT 1;\nSERVER\n{RESET};\nLOCAL\n", False),
        ("sh", f"cat <<'SQL'\n$CLICKHOUSE_CLIENT -q '{RESET}'\nSQL\n# $CLICKHOUSE_CLIENT -q '{RESET}'", False),
        ("sql", f"SELECT formatQuerySingleLine('SELECT 1; {RESET}');\nEXPLAIN SYNTAX {RESET};", False),
        ("sql", f"-- {RESET}\n# {RESET}\n/* {RESET} */ SELECT 1;", False),
    ],
    ids=[
        "quoted-heredoc",
        "indented-heredoc",
        "short-options",
        "separate-short-options",
        "multiquery-option",
        "positional-query",
        "multiline-query",
        "long-query-option",
        "heredoc-sql-comment",
        "here-string",
        "exit-trap",
        "exit-trap-with-command-list",
        "quoted-substitution",
        "nested-quoted-substitution",
        "substitution-heredoc",
        "backtick-substitution",
        "brace-group",
        "local-exit-trap",
        "local-substitution",
        "local-brace-group",
        "inert-trap-text",
        "single-quoted-substitution-text",
        "escaped-substitution-text",
        "inert-heredoc-substitution",
        "non-query-option",
        "local-query",
        "local-heredoc",
        "chained-local-heredoc",
        "chained-server-heredoc",
        "separate-heredoc-owners",
        "inert-script-text",
        "syntax",
        "comments",
    ],
)
def test_style_check_distinguishes_server_bulk_resets(monkeypatch, tmp_path, suffix, source, rejected):
    monkeypatch.chdir(TESTS.parent)
    suite = tmp_path / "0_stateless"
    suite.mkdir()
    fixture = suite / f"99999_fixture.{suffix}"
    fixture.write_text(source, encoding="utf-8")
    errors = check_failpoints_are_disabled([str(fixture)])
    if rejected:
        assert f"executes `{RESET}` on the shared server" in errors
    else:
        assert not errors


def test_runner_and_exclusions_invalidate_stress_and_upgrade_cache():
    jobs = JobConfigs.stress_test_jobs + JobConfigs.stress_test_azure_jobs + JobConfigs.cfi_stress_job + JobConfigs.upgrade_test_jobs
    for job in jobs:
        for path in (RUNNER, EXCLUSIONS):
            dependency = str(path.relative_to(TESTS.parent))
            assert job.is_affected_by([dependency]), (job.name, dependency)
