from pathlib import Path

from ci.jobs.promql_compliance_job import _suite_row
from ci.jobs.scripts.job_hooks.promql_compliance_comment_hook import _build_body
from ci.jobs.scripts.job_hooks.promql_compliance_s3 import (
    SUITE_COMPLIANCE,
    SUITE_EXTENDED,
    SUITE_NATIVE_HISTOGRAMS,
    _baseline_payload_ok,
    build_result_payload,
    suites_from_payload,
)
from tests.integration.test_prometheus_protocols import promqltest_loader as promqltest


def test_legacy_payload_is_compliance_only():
    legacy = {"pct": 95.18, "passed": 512, "failed": 20, "unsupported": 7, "total": 539}
    assert _baseline_payload_ok(legacy)
    suites = suites_from_payload(legacy)
    assert list(suites) == [SUITE_COMPLIANCE]
    assert suites[SUITE_COMPLIANCE]["passed"] == 512


def test_v2_payload_round_trip():
    payload = build_result_payload(
        {"pct": 95.18, "passed": 512, "failed": 20, "unsupported": 7, "total": 539},
        {
            "pct": 40.0,
            "passed": 400,
            "failed": 500,
            "unsupported": 100,
            "total": 1000,
            "upstream_sha": "abc",
            "excluded_native_histogram": 12,
            "excluded_assertions": 8,
            "excluded_files": ["info.test"],
        },
    )
    assert payload["schema_version"] == 2
    assert _baseline_payload_ok(payload)
    suites = suites_from_payload(payload)
    assert SUITE_EXTENDED in suites
    assert suites[SUITE_EXTENDED]["excluded_native_histogram"] == 12


def test_missing_extended_suite_has_no_baseline():
    current = {"pct": 41.0, "passed": 41, "failed": 50, "unsupported": 9, "total": 100}
    row = _suite_row(SUITE_EXTENDED, current, None)
    assert row["has_baseline"] is False
    assert row["base_pct"] is None
    assert row["delta"] is None


def test_comment_renders_two_rows_and_na_baseline():
    body = _build_body(
        {
            "baseline_source": "S3 master `abcdef012`",
            "from_zero": False,
            "s3_sha": "a" * 40,
            "result_json_url": "https://example.test/result.json",
            "suites": [
                _suite_row(
                    SUITE_COMPLIANCE,
                    {"pct": 95.18, "passed": 512, "failed": 20, "unsupported": 7},
                    {"pct": 95.18, "passed": 512, "failed": 20, "unsupported": 7},
                ),
                _suite_row(
                    SUITE_EXTENDED,
                    {
                        "pct": 40.0,
                        "passed": 400,
                        "failed": 500,
                        "unsupported": 100,
                        "excluded_native_histogram": 3,
                        "excluded_assertions": 2,
                        "upstream_sha": "3da2514eff5ce503de2e8f355cae8ca58a2a35ed",
                    },
                    None,
                ),
            ],
        }
    )
    assert "| Prometheus compliance |" in body
    assert "| Extended support (upstream engine tests) |" in body
    assert "n/a" in body
    assert "Uploaded compliance JSON" in body
    assert "native-histogram exclusions: 3" in body
    assert "Made with" not in body


def test_comment_renders_native_histograms_below_extended_support():
    payload = build_result_payload(
        {"pct": 100.0, "passed": 539, "failed": 0, "unsupported": 0, "total": 539},
        {
            "pct": 94.63,
            "passed": 705,
            "failed": 17,
            "unsupported": 23,
            "total": 745,
            "upstream_sha": "3da2514eff5ce503de2e8f355cae8ca58a2a35ed",
            "excluded_native_histogram": 0,
            "excluded_assertions": 248,
        },
        {
            "pct": 13.45,
            "passed": 64,
            "failed": 239,
            "unsupported": 173,
            "total": 476,
            "upstream_sha": "3da2514eff5ce503de2e8f355cae8ca58a2a35ed",
            "excluded_native_histogram": 0,
            "excluded_assertions": 373,
        },
    )
    suites = suites_from_payload(payload)
    assert list(suites) == [
        SUITE_COMPLIANCE,
        SUITE_EXTENDED,
        SUITE_NATIVE_HISTOGRAMS,
    ]

    body = _build_body(
        {
            "baseline_source": "S3 master `abcdef012`",
            "from_zero": False,
            "s3_sha": "a" * 40,
            "result_json_url": "https://example.test/result.json",
            "suites": [
                _suite_row(
                    SUITE_COMPLIANCE,
                    suites[SUITE_COMPLIANCE],
                    suites[SUITE_COMPLIANCE],
                ),
                _suite_row(
                    SUITE_EXTENDED,
                    suites[SUITE_EXTENDED],
                    suites[SUITE_EXTENDED],
                ),
                _suite_row(
                    SUITE_NATIVE_HISTOGRAMS,
                    suites[SUITE_NATIVE_HISTOGRAMS],
                    None,
                ),
            ],
        }
    )
    ext_pos = body.index("| Extended support (upstream engine tests) |")
    nh_pos = body.index("| Native histograms (upstream engine tests) |")
    assert ext_pos < nh_pos
    assert "native-histogram exclusions" not in body


def test_loader_routes_native_histograms_and_expands_schemas(tmp_path: Path):
    expanded = promqltest.expand_histogram_token(
        "{{schema:-1 sum:4 count:1 buckets:[1] offset:1}}+{{schema:0 sum:4 count:4 buckets:[2 2] offset:1}}x1"
    )
    assert len(expanded) == 2
    assert expanded[1].schema == -1
    assert expanded[1].count == 5.0
    assert expanded[1].sum == 8.0
    assert expanded[1].positive == [(1, 5.0)]

    test_file = tmp_path / "sample.test"
    test_file.write_text(
        "load_with_nhcb 5m\n"
        "\tdemo_bucket{le=\"1\"} 0+2x2\n"
        "\tdemo_bucket{le=\"+Inf\"} 0+4x2\n"
        "\tdemo_sum 0+10x2\n"
        "\tdemo_count 0+4x2\n\n"
        "eval instant at 10m rate(demo_bucket[5m])\n"
        "\t{le=\"1\"} 0.006666666666666667\n\n"
        "eval instant at 10m histogram_count(demo)\n"
        "\t{} 8\n"
    )
    scenarios = promqltest.parse_test_file(test_file)
    assert len(scenarios) == 1
    rows = promqltest.load_insert_values(scenarios[0].loads[0])
    assert len(rows) == 5
    assert any("('demo', {}, [], [" in row and "-53" in row for row in rows)
    evals = scenarios[0].evals
    assert not promqltest.is_native_histogram_eval(evals[0])
    assert promqltest.is_native_histogram_eval(evals[1])
