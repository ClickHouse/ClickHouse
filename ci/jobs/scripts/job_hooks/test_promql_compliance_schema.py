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
            "pct": 94.6721,
            "passed": 693,
            "failed": 16,
            "unsupported": 23,
            "total": 732,
            "upstream_sha": "3da2514eff5ce503de2e8f355cae8ca58a2a35ed",
            "excluded_native_histogram": 0,
            "excluded_assertions": 121,
        },
        {
            "pct": 14.5194,
            "passed": 71,
            "failed": 55,
            "unsupported": 363,
            "total": 489,
            "upstream_sha": "3da2514eff5ce503de2e8f355cae8ca58a2a35ed",
            "excluded_native_histogram": 0,
            "excluded_assertions": 500,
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


def test_suite_row_drops_baseline_on_case_set_mismatch():
    legacy_baseline = {
        "pct": 94.6721,
        "passed": 693,
        "failed": 16,
        "unsupported": 23,
        "total": 732,
        "upstream_sha": "3da2514eff5ce503de2e8f355cae8ca58a2a35ed",
        "excluded_files": ["histograms.test", "info.test", "native_histograms.test"],
        "excluded_native_histogram": 149,
        "excluded_assertions": 248,
    }
    different_total = dict(legacy_baseline, pct=94.6309, passed=705, failed=17, total=745)
    row = _suite_row(SUITE_EXTENDED, different_total, legacy_baseline)
    assert row["has_baseline"] is False
    assert row["base_pct"] is None
    assert row["base_passed"] is None
    assert row["delta"] is None

    different_sha = dict(legacy_baseline, upstream_sha="0" * 40)
    assert _suite_row(SUITE_EXTENDED, different_sha, legacy_baseline)["delta"] is None

    same_cases_moved_exclusions = dict(
        legacy_baseline,
        excluded_files=["info.test"],
        excluded_native_histogram=0,
        excluded_assertions=121,
        case_set_sha256=promqltest.case_set_sha256(["a:1", "b:2"]),
    )
    matched_legacy = _suite_row(
        SUITE_EXTENDED, same_cases_moved_exclusions, legacy_baseline
    )
    assert matched_legacy["has_baseline"] is True
    assert matched_legacy["delta"] == 0.0

    swapped_cases = dict(
        same_cases_moved_exclusions,
        case_set_sha256=promqltest.case_set_sha256(["a:1", "c:3"]),
    )
    dropped_swap = _suite_row(
        SUITE_EXTENDED, swapped_cases, same_cases_moved_exclusions
    )
    assert dropped_swap["has_baseline"] is False
    assert dropped_swap["delta"] is None

    same_set = dict(same_cases_moved_exclusions, pct=95.0, passed=695, failed=14)
    matched = _suite_row(SUITE_EXTENDED, same_set, same_cases_moved_exclusions)
    assert matched["has_baseline"] is True
    assert round(matched["delta"], 4) == 0.3279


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
        "load 5m\n"
        "\tplain_metric 1+1x2\n\n"
        "eval instant at 10m plain_metric\n"
        "\tplain_metric 3\n\n"
        "clear\n\n"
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
    assert len(scenarios) == 2
    assert not promqltest.is_native_histogram_eval(scenarios[0].evals[0])

    rows = promqltest.load_insert_values(scenarios[1].loads[0])
    assert len(rows) == 5
    assert any("('demo', {}, [], [" in row and "-53" in row for row in rows)
    evals = scenarios[1].evals
    assert not promqltest.is_native_histogram_eval(evals[0])
    assert promqltest.is_native_histogram_eval(evals[1])
    assert evals[0].required_native_histogram_kinds() == frozenset()
    assert evals[1].required_native_histogram_kinds() == frozenset({"cbh"})

    assert not promqltest.is_native_histogram_eval(_eval_by_id("histograms.test:1134"))
    assert not promqltest.is_native_histogram_eval(_eval_by_id("operators.test:947"))
    assert promqltest.is_native_histogram_eval(_eval_by_id("histograms.test:1141"))


def test_unparsed_expected_histogram_line_is_excluded(tmp_path: Path):
    test_file = tmp_path / "unparsed_hist.test"
    test_file.write_text(
        "load 5m\n"
        "\tplain_metric 1\n\n"
        "eval instant at 5m plain_metric\n"
        "\tplain_metric {{unknown_key:1}}\n"
    )
    case = promqltest.parse_test_file(test_file)[0].evals[0]
    assert case.unparsed_expected is True
    assert case.native_histogram is False
    assert case.expected_series == []
    assert promqltest.classify_eval(case) == "excluded_assertion"


def _eval_by_id(eval_id: str) -> promqltest.EvalCase:
    for scenario in promqltest.parse_all_files():
        for case in scenario.evals:
            if case.eval_id == eval_id:
                return case
    raise AssertionError(f"eval not found: {eval_id}")


def test_compare_http_eval_scores_json_histograms(tmp_path: Path):
    test_file = tmp_path / "hist.test"
    test_file.write_text(
        "load 1m\n"
        "\texp_hist {{schema:0 sum:2 count:5 z_bucket:1 z_bucket_w:0.1 buckets:[1 2] n_buckets:[1]}}\n"
        "\tcbh_hist {{schema:-53 sum:5 count:4 custom_values:[5 10] buckets:[1 2 1]}}\n"
        "\tmixed_hist 1 {{schema:0 sum:5 count:4 buckets:[1 2 1]}}\n\n"
        "eval instant at 1m exp_hist\n"
        "\texp_hist {{schema:0 sum:2 count:5 z_bucket:1 z_bucket_w:0.1 buckets:[1 2] n_buckets:[1]}}\n\n"
        "eval range from 0 to 1m step 1m cbh_hist\n"
        "\tcbh_hist {{schema:-53 sum:5 count:4 custom_values:[5 10] buckets:[1 2 1]}}\n\n"
        "eval range from 0 to 1m step 1m mixed_hist\n"
        "\tmixed_hist 1 {{schema:0 sum:5 count:4 buckets:[1 2 1]}}\n"
    )
    evals = promqltest.parse_test_file(test_file)[0].evals
    exp_case, cbh_case, mixed_case = evals

    exp_payload = {
        "resultType": "vector",
        "result": [
            {
                "metric": {"__name__": "exp_hist"},
                "histogram": [
                    60,
                    {
                        "count": "5",
                        "sum": "2",
                        "buckets": [
                            [1, "-1", "-0.5", "1"],
                            [3, "-0.1", "0.1", "1"],
                            [0, "0.5", "1", "1"],
                            [0, "1", "2", "2"],
                        ],
                    },
                ],
            }
        ],
    }
    assert promqltest.compare_http_eval(exp_case, exp_payload, None) == ("passed", "")

    bad_exp_payload = {
        "resultType": "vector",
        "result": [
            {
                "metric": {"__name__": "exp_hist"},
                "histogram": [
                    60,
                    {
                        "count": "5",
                        "sum": "2",
                        "buckets": [
                            [1, "-1", "-0.5", "1"],
                            [3, "-0.1", "0.1", "1"],
                            [0, "0.5", "1", "9"],
                            [0, "1", "2", "2"],
                        ],
                    },
                ],
            }
        ],
    }
    status, _ = promqltest.compare_http_eval(exp_case, bad_exp_payload, None)
    assert status == "failed"

    cbh_payload = {
        "resultType": "matrix",
        "result": [
            {
                "metric": {"__name__": "cbh_hist"},
                "histograms": [
                    [
                        0,
                        {
                            "count": "4",
                            "sum": "5",
                            "buckets": [
                                [3, "-Inf", "5", "1"],
                                [0, "5", "10", "2"],
                                [0, "10", "+Inf", "1"],
                            ],
                        },
                    ]
                ],
            }
        ],
    }
    assert promqltest.compare_http_eval(cbh_case, cbh_payload, None) == ("passed", "")

    real_cbh_case = _eval_by_id("native_histograms.test:1086")
    assert promqltest.classify_eval(real_cbh_case) is None
    real_cbh_hist = {
        "count": "4",
        "sum": "5",
        "buckets": [[3, "-Inf", "5", "1"], [0, "5", "10", "2"], [0, "10", "+Inf", "1"]],
    }
    real_cbh_payload = {
        "resultType": "vector",
        "result": [{"metric": {}, "histogram": [300, real_cbh_hist]}],
    }
    assert promqltest.compare_http_eval(real_cbh_case, real_cbh_payload, None) == ("passed", "")

    neg_zero_hist = promqltest.HistogramSample(
        schema=0, zero_threshold=0.1, zero_count=-2.0, positive=[(0, 1.0)]
    )
    assert promqltest._expected_histogram_buckets(neg_zero_hist) == [(0, 0.5, 1.0, 1.0)]

    clipped_exp_hist = promqltest.HistogramSample(
        schema=-1,
        zero_threshold=0.5,
        zero_count=2.0,
        positive=[(-1, 3.0), (0, 10.0)],
        negative=[(-1, 4.0), (0, 5.0)],
    )
    assert promqltest._expected_histogram_buckets(clipped_exp_hist) == [
        (1, -1.0, -0.5, 5.0),
        (3, -0.5, 0.5, 2.0),
        (0, 0.5, 1.0, 10.0),
    ]

    for unverifiable_id in (
        "native_histograms.test:6",
        "native_histograms.test:176",
        "native_histograms.test:1596",
        "native_histograms.test:2073",
        "native_histograms.test:2243",
        "native_histograms.test:2246",
        "native_histograms.test:2266",
        "native_histograms.test:2269",
        "native_histograms.test:2338",
    ):
        assert promqltest.classify_eval(_eval_by_id(unverifiable_id)) == "excluded_assertion"

    assert promqltest._histogram_http_json_unverifiable(
        promqltest.HistogramSample(schema=-53, custom_values=[1.0, 2.0, 3.0], positive=[(0, 1.0)])
    )
    assert promqltest._histogram_http_json_unverifiable(
        promqltest.HistogramSample(schema=0, zero_threshold=0.5, zero_count=0.0, positive=[(0, 1.0)])
    )
    assert promqltest._histogram_http_json_unverifiable(
        promqltest.HistogramSample(schema=0, zero_threshold=0.5, zero_count=2.0, positive=[(0, 10.0)])
    )

    empty_vector = {"resultType": "vector", "result": []}
    status, _ = promqltest.compare_http_eval(exp_case, empty_vector, None)
    assert status == "unsupported"

    float_only_vector = {
        "resultType": "vector",
        "result": [{"metric": {"__name__": "exp_hist"}, "value": [60, "5"]}],
    }
    status, _ = promqltest.compare_http_eval(exp_case, float_only_vector, None)
    assert status == "unsupported"

    float_only_mixed = {
        "resultType": "matrix",
        "result": [{"metric": {"__name__": "mixed_hist"}, "values": [[0, "1"]]}],
    }
    status, _ = promqltest.compare_http_eval(mixed_case, float_only_mixed, None)
    assert status == "unsupported"

    mixed_ok = {
        "resultType": "matrix",
        "result": [
            {
                "metric": {"__name__": "mixed_hist"},
                "values": [[0, "1"]],
                "histograms": [
                    [
                        60,
                        {
                            "count": "4",
                            "sum": "5",
                            "buckets": [
                                [0, "0.5", "1", "1"],
                                [0, "1", "2", "2"],
                                [0, "2", "4", "1"],
                            ],
                        },
                    ]
                ],
            }
        ],
    }
    assert promqltest.compare_http_eval(mixed_case, mixed_ok, None) == ("passed", "")

    range_case = _eval_by_id("native_histograms.test:1234")
    supported = frozenset({"exp", "cbh"})
    ordered_matrix = {
        "resultType": "matrix",
        "result": [{"metric": {}, "values": [[0, "2"], [360, "2"], [720, "3"]]}],
    }
    assert promqltest.compare_http_eval(
        range_case, ordered_matrix, None, supported_nh_kinds=supported
    ) == ("passed", "")

    reversed_matrix = {
        "resultType": "matrix",
        "result": [{"metric": {}, "values": [[720, "3"], [360, "2"], [0, "2"]]}],
    }
    assert (
        promqltest.compare_http_eval(
            range_case, reversed_matrix, None, supported_nh_kinds=supported
        )[0]
        == "failed"
    )

    duplicate_series_matrix = {
        "resultType": "matrix",
        "result": [
            {"metric": {}, "values": [[0, "2"]]},
            {"metric": {}, "values": [[360, "2"], [720, "3"]]},
        ],
    }
    assert (
        promqltest.compare_http_eval(
            range_case, duplicate_series_matrix, None, supported_nh_kinds=supported
        )[0]
        == "failed"
    )


def test_sql_literal_escapes_backslashes_and_expect_fail_rejects_parse_errors():
    expr = r'histogram_quantile(0.99, {__name__=~"request_duration_seconds\\d*_bucket"})'
    assert r"\\\\d*" in promqltest.sql_literal(expr)

    fail_case = promqltest.EvalCase(
        eval_id="histograms.test:668",
        file_name="histograms.test",
        line=668,
        kind="instant",
        expr='histogram_quantiles(testhistogram3, "start", 0, 0.5, 1)',
        time_s=3000.0,
        expect_fail=True,
    )
    parse_err = (
        "Code: 756. DB::Exception: mismatched input '(' expecting <EOF> "
        "while parsing PromQL query. (CANNOT_PARSE_PROMQL_QUERY)"
    )
    not_impl_err = "Code: 48. DB::Exception: Function 'x' is not implemented. (NOT_IMPLEMENTED)"
    dup_err = (
        "Code: 768. DB::Exception: Multiple series have the same tags, "
        "duplicate series in the same result set are not allowed. (CANNOT_EXECUTE_PROMQL_QUERY)"
    )

    assert promqltest.compare_eval(fail_case, "", parse_err)[0] == "unsupported"
    assert promqltest.compare_http_eval(fail_case, None, parse_err)[0] == "unsupported"
    assert promqltest.compare_eval(fail_case, "", not_impl_err)[0] == "unsupported"
    assert promqltest.compare_http_eval(fail_case, None, not_impl_err)[0] == "unsupported"
    assert promqltest.compare_eval(fail_case, "", dup_err) == ("passed", "")
    assert promqltest.compare_http_eval(fail_case, None, dup_err) == ("passed", "")

    for status_code, body, raw in (
        (404, {"status": "error", "errorType": "not_found", "error": "Table missing. (UNKNOWN_TABLE)"}, ""),
        (500, {"status": "error", "errorType": "internal", "error": "Bad schema. (INCOMPATIBLE_SCHEMA)"}, ""),
        (403, None, "Forbidden"),
    ):
        _, infra_err = promqltest.parse_http_api_response(status_code, body, raw)
        assert promqltest.compare_http_eval(fail_case, None, infra_err)[0] == "failed"

    transport_err = promqltest.EvalError("connection refused", is_query_error=False)
    assert promqltest.compare_http_eval(fail_case, None, transport_err)[0] == "failed"

    for msg, expected in ((dup_err, "passed"), (parse_err, "unsupported"), (not_impl_err, "unsupported")):
        _, api_err = promqltest.parse_http_api_response(
            400, {"status": "error", "errorType": "bad_data", "error": msg}
        )
        assert promqltest.compare_http_eval(fail_case, None, api_err)[0] == expected


def test_compare_http_eval_gates_dropped_native_histogram_inputs():
    empty_vector = {"resultType": "vector", "result": []}
    empty_matrix = {"resultType": "matrix", "result": []}

    for eval_id, payload in (
        ("operators.test:978", empty_vector),
        ("operators.test:980", empty_matrix),
        ("functions.test:1831", empty_vector),
    ):
        assert promqltest.compare_http_eval(
            _eval_by_id(eval_id), payload, None, supported_nh_kinds=frozenset()
        )[0] == "unsupported"

    assert promqltest.compare_http_eval(
        _eval_by_id("operators.test:964"), empty_vector, None, supported_nh_kinds=frozenset()
    ) == ("passed", "")
    assert promqltest.compare_http_eval(
        _eval_by_id("operators.test:978"), empty_vector, None, supported_nh_kinds=frozenset({"cbh"})
    ) == ("passed", "")

    for eval_id, expected_ts in (
        ("functions.test:536", 0),
        ("functions.test:539", 0),
        ("functions.test:542", 0),
        ("functions.test:545", 10),
        ("functions.test:548", 10),
    ):
        case = _eval_by_id(eval_id)
        assert case.required_native_histogram_kinds() == frozenset()
        float_vector = {
            "resultType": "vector",
            "result": [{"metric": {}, "value": [case.time_s, str(expected_ts)]}],
        }
        assert promqltest.compare_http_eval(
            case, float_vector, None, supported_nh_kinds=frozenset()
        ) == ("passed", "")

    future_case = _eval_by_id("functions.test:551")
    assert future_case.required_native_histogram_kinds() == frozenset({"exp"})
    assert (
        promqltest.compare_http_eval(
            future_case, empty_vector, None, supported_nh_kinds=frozenset()
        )[0]
        == "unsupported"
    )

    changes_boundary_case = _eval_by_id("functions.test:90")
    assert changes_boundary_case.required_native_histogram_kinds() == frozenset()
    assert promqltest.compare_http_eval(
        changes_boundary_case, empty_vector, None, supported_nh_kinds=frozenset()
    ) == ("passed", "")

    absent_over_time_case = _eval_by_id("functions.test:2145")
    assert absent_over_time_case.required_native_histogram_kinds() == frozenset()
    absent_one = {
        "resultType": "vector",
        "result": [{"metric": {}, "value": [absent_over_time_case.time_s, "1"]}],
    }
    assert promqltest.compare_http_eval(
        absent_over_time_case, absent_one, None, supported_nh_kinds=frozenset()
    ) == ("passed", "")

    absent_subquery_case = _eval_by_id("functions.test:2148")
    assert absent_subquery_case.required_native_histogram_kinds() == frozenset({"exp"})
    assert (
        promqltest.compare_http_eval(
            absent_subquery_case, absent_one, None, supported_nh_kinds=frozenset()
        )[0]
        == "unsupported"
    )
