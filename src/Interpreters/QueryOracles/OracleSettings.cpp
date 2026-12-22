#include <Interpreters/QueryOracles/OracleSettings.h>

#include <vector>

namespace DB
{

std::span<const PinnedSetting> oraclePinnedSettings()
{
    /// Built once. Order is irrelevant (all applied unconditionally). The `why` strings are
    /// the curation record; keep them when adding a row.
    static const std::vector<PinnedSetting> pins = []
    {
        std::vector<PinnedSetting> p;

        /// No recursive fuzzing / oracle re-entry from oracle sub-queries and fixture DDL.
        p.push_back({"ast_fuzzer_runs", Field(Float64(0)), "no recursive fuzzing in nested oracle queries"});
        p.push_back({"ast_fuzzer_oracle", Field(false), "no recursive oracle checks in nested oracle queries"});

        /// The oracles compare and parse TabSeparated text: a setting of the session or of a settings
        /// profile (which the fixture context keeps) must not change its bytes. With CRLF line ends
        /// a row keeps its `\r`, so a scalar probe reads `0\r` instead of `0`.
        p.push_back({"output_format_tsv_crlf_end_of_line", Field(false), "TSV rows end with a line feed only"});
        p.push_back({"format_tsv_null_representation", Field("\\N"), "NULL is the default backslash-N in the compared TSV"});
        p.push_back({"output_format_decimal_trailing_zeros", Field(false), "decimals print as the oracles expect"});
        /// With it a float zero prints as `-0.` or `0.`, which the signed-zero comparison does not take for a zero.
        p.push_back({"output_format_always_write_decimal_point_in_float_and_decimal", Field(false), "floats print as the oracles expect"});
        p.push_back({"bool_true_representation", Field("true"), "Bool prints as the oracles expect"});
        p.push_back({"bool_false_representation", Field("false"), "Bool prints as the oracles expect"});
        p.push_back({"date_time_output_format", Field("simple"), "DateTime prints as the oracles expect"});
        p.push_back({"date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands", Field(false),
                     "DateTime64 prints as the oracles expect"});
        p.push_back({"interval_output_format", Field("numeric"), "Interval prints as the oracles expect"});
        p.push_back({"output_format_float_precision", Field(UInt64(0)), "floats print in their shortest round-trip form"});
        p.push_back({"output_format_trim_fixed_string", Field(false), "FixedString prints with its trailing zero bytes"});
        /// The query-construction settings wrap every query of the oracles: `select = '0'` makes each
        /// `SELECT 0 FROM (<query>)`, and `filter` / `order` / `sort` / `page` (with `limit` / `offset` below)
        /// filter, reorder or cut its rows. A result filter and table filters drop rows of one query
        /// differently than of its rewrite (the filter of an aggregate's result is not the filter of its
        /// partitions), and the query cache returns the rows of an earlier execution.
        for (const auto * name : {"select", "filter", "order", "sort", "additional_result_filter"})
            p.push_back({name, Field(String("")), "no query-construction wrapping or result filter on oracle queries"});
        p.push_back({"page", Field(Float64(0)), "no query-construction paging on oracle queries"});
        p.push_back({"additional_table_filters", Field(Map()), "oracle queries read every row of their tables"});
        p.push_back({"use_query_cache", Field(false), "oracle queries execute, not read cached results"});
        /// GROUP BY and ORDER BY of a Variant or Dynamic key are refused by default because "it can lead to unexpected
        /// results": the fuzzer may allow them for its own queries, but an oracle cannot compare their results (DISTINCT
        /// and GROUP BY of a `Dynamic` holding `Array(JSON)` disagreed). With these off such a rewrite fails and is skipped.
        p.push_back({"allow_suspicious_types_in_group_by", Field(false), "Variant/Dynamic GROUP BY keys give unexpected results"});
        p.push_back({"allow_suspicious_types_in_order_by", Field(false), "Variant/Dynamic ORDER BY keys give unexpected results"});
        /// Extremes add rows to the result.
        p.push_back({"extremes", Field(false), "no extra rows in the compared result"});

        /// The oracle's own wall-clock cap (throws, never truncates).
        p.push_back({"max_execution_time", Field(UInt64(10)), "oracle sub-query time cap"});

        /// A seed's `SET aggregate_functions_null_for_empty = 1` would leak into oracle
        /// sub-queries and break NoREC: `count()` over zero input rows becomes NULL while
        /// `countIf` still aggregates every row and returns 0.
        p.push_back({"aggregate_functions_null_for_empty", Field(false), "NoREC: count() vs countIf() must agree on empty input"});
        /// With this on, `count()` over an empty input returns zero rows while the NoREC
        /// `countIf` form returns one `0` row.
        p.push_back({"empty_result_for_aggregation_by_empty_set", Field(false), "NoREC: empty-input aggregation must return one row"});

        /// Constraint-based optimization trusts `CONSTRAINT ... ASSUME ...` without checking;
        /// corpus tables violate their ASSUME, so a predicate simplified via the false
        /// assumption in one rewrite but evaluated on real data in another legitimately
        /// disagrees. Pin the constraint optimizer (and the CNF conversion feeding it) off.
        p.push_back({"optimize_using_constraints", Field(false), "do not trust unchecked ASSUME constraints"});
        p.push_back({"convert_query_to_cnf", Field(false), "feeds optimize_using_constraints"});

        /// A hash join compares a `Dynamic` key with a non-`Dynamic` one by type, unlike `equals`;
        /// `TLP WHERE` lets the optimizer move an equality between WHERE and the JOIN keys, so a
        /// leaked `allow_dynamic_type_in_join_keys = 1` could change semantics across rewrites.
        p.push_back({"allow_dynamic_type_in_join_keys", Field(false), "Dynamic join-key compares by type; WHERE<->join-key relocation must not change results"});

        /// Neutralize session-leaked read/result caps that would truncate oracle sub-queries
        /// asymmetrically. The oracle's own caps (max_result_rows/bytes below) throw instead.
        for (const auto * cap : {"max_rows_to_read", "max_bytes_to_read",
                                 "max_rows_to_read_leaf", "max_bytes_to_read_leaf",
                                 "max_rows_to_group_by", "max_rows_to_sort", "max_bytes_to_sort",
                                 "max_rows_in_distinct", "max_bytes_in_distinct",
                                 "max_rows_to_transfer", "max_bytes_to_transfer",
                                 "max_rows_in_join", "max_bytes_in_join",
                                 "max_rows_in_set", "max_bytes_in_set",
                                 "max_estimated_execution_time",
                                 /// a final LIMIT/OFFSET on every result is non-distributive over rewrites.
                                 "limit", "offset"})
            p.push_back({cap, Field(UInt64(0)), "neutralize leaked read/result cap (would truncate one side)"});
        for (const auto * mode : {"read_overflow_mode", "read_overflow_mode_leaf",
                                  "group_by_overflow_mode", "sort_overflow_mode",
                                  "distinct_overflow_mode", "transfer_overflow_mode",
                                  "join_overflow_mode", "set_overflow_mode",
                                  "timeout_overflow_mode"})
            p.push_back({mode, Field(String("throw")), "leaked overflow mode must throw, not silently break"});

        /// Session-leaked `SET use_skip_indexes_if_final = 1, ..._exact_mode = 0` would keep
        /// stale FINAL row versions in oracle sub-queries.
        p.push_back({"use_skip_indexes_if_final_exact_mode", Field(true), "exact FINAL under skip indexes"});
        /// A leaked `SET extremes = 1` would append extremes blocks (counted as data rows).
        p.push_back({"extremes", Field(false), "no extremes blocks in oracle results"});

        /// Cap result size so oracle sub-queries cannot allocate unbounded memory; throw (not
        /// break) so the caller's `output.size() > MAX_ORACLE_OUTPUT_SIZE` post-check is not
        /// defeated by a silently truncated result sitting exactly at the cap.
        p.push_back({"max_result_rows", Field(UInt64(MAX_ORACLE_RESULT_ROWS)), "oracle result row cap (throws)"});
        p.push_back({"max_result_bytes", Field(UInt64(MAX_ORACLE_OUTPUT_SIZE)), "oracle result byte cap (throws)"});
        p.push_back({"result_overflow_mode", Field(String("throw")), "result cap must throw, not truncate"});

        /// Run oracle sub-queries single-threaded so the nested pipeline cannot have
        /// background-pool workers running while the caller tears the pipeline down. TSan
        /// caught a heap-use-after-free that fired exactly in that window; constraining the
        /// nested execution to the caller thread closes the race. Do NOT raise these without
        /// the dedicated TSan-soak validation milestone.
        p.push_back({"max_threads", Field(UInt64(1)), "single-thread pin closes a pipeline-teardown UAF (TSan)"});
        p.push_back({"max_insert_threads", Field(UInt64(1)), "single-thread pin (see max_threads)"});
        p.push_back({"max_final_threads", Field(UInt64(1)), "single-thread pin (see max_threads)"});
        p.push_back({"output_format_parallel_formatting", Field(false), "single-thread pin (see max_threads)"});

        /// `SET implicit_transaction=1` would wrap oracle statements in a transaction under which
        /// DDL / unsupported statement kinds throw NOT_IMPLEMENTED, silently disabling every fixture
        /// oracle, so it is pinned off. `readonly` and `allow_ddl` are deliberately NOT pinned: they
        /// are caller-owned access gates (CLI `--readonly`, idempotent HTTP methods, user profiles),
        /// not leaked tuning knobs, and overriding them would let a read-only request create and drop
        /// scratch objects. `OracleFixture` fails closed instead: it reports `valid() == false` when
        /// the base context is read-only or DDL is disallowed, and the fixture oracles skip.
        p.push_back({"implicit_transaction", Field(false), "oracle statements must not run inside an implicit transaction (DDL throws)"});

        /// The rows are collected as TabSeparated text: an inherited `format` / `output_format`
        /// override wins over the context's default format, and HTTP framing wraps rows in packets.
        p.push_back({"format", Field(String("")), "inherited format override would change the collected row text"});
        p.push_back({"output_format", Field(String("TabSeparated")), "rows are compared as TabSeparated text"});
        p.push_back({"framing_output_format", Field(String("None")), "rows are compared without HTTP framing"});

        /// A fixture seed INSERT routed to the async insert queue may not be committed before the reads.
        p.push_back({"async_insert", Field(false), "fixture seed INSERTs must commit before the reads"});
        /// With `create_if_not_exists` a CREATE of a name that already exists succeeds without creating
        /// anything, and the fixture would then take ownership of (and later drop) a table it did not
        /// create, such as one `preserve()` left behind for triage.
        p.push_back({"create_if_not_exists", Field(false), "a fixture CREATE must fail on an existing name"});
        /// A leaked drop-ignore probability (stress runner) would leave the fixture tables behind.
        p.push_back({"ignore_drop_queries_probability", Field(Float64(0)), "fixture cleanup DROP must not be ignored"});

        return p;
    }();

    return {pins.data(), pins.size()};
}

bool isPinnedByOracleContext(std::string_view name)
{
    for (const auto & pin : oraclePinnedSettings())
        if (pin.name == name)
            return true;
    return false;
}

}
