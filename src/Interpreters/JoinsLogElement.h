#pragma once

#include <Columns/IColumn_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Joins.h>
#include <Core/NamesAndAliases.h>
#include <DataTypes/IDataType_fwd.h>
#include <base/Decimal.h>
#include <base/types.h>
#include <Storages/ColumnsDescription.h>

#include <optional>


namespace DB
{

/// One runtime filter built from the build side of a join.
struct JoinsLogRuntimeFilter
{
    String name;
    String build_column;
    String probe_column;
    String kind;
    String disabled_reason;
    std::optional<UInt64> keys;
    std::optional<UInt64> bytes;
    std::optional<Float64> set_bits_ratio;
    std::optional<UInt64> build_time_us;
    UInt64 rows_checked = 0;
    UInt64 rows_passed = 0;
    UInt64 rows_skipped = 0;
    UInt64 rows_before_ready = 0;
    UInt64 check_time_us = 0;
};

/// One join a query executed. The sides are the physical ones: the probe side is the one streamed
/// through the join, the build side is the one the join keeps, for a hash join in its hash table.
struct JoinsLogElement
{
    time_t event_time{};
    Decimal64 event_time_microseconds{};

    String query_id;
    String initial_query_id;
    UInt64 normalized_query_hash{};
    /// The same numbering as `system.processors_profile_log.plan_step`.
    UInt64 plan_step{};
    Int32 exception_code{};

    String algorithm;
    JoinKind kind{};
    JoinStrictness strictness{};
    bool is_filled = false;
    VectorWithMemoryTracking<String> probe_keys;
    VectorWithMemoryTracking<String> build_keys;
    VectorWithMemoryTracking<String> key_types;
    UInt32 disjuncts{};
    bool has_residual_condition = false;
    String hash_table_type;

    std::optional<UInt64> build_rows;
    std::optional<UInt64> build_matched_rows;
    std::optional<UInt64> hash_table_entries;
    std::optional<UInt64> hash_table_peak_bytes;
    std::optional<UInt64> grace_buckets;
    std::optional<UInt64> spilled_probe_bytes;
    std::optional<UInt64> spilled_build_bytes;
    std::optional<UInt64> build_time_us;

    std::optional<UInt64> probe_rows;
    std::optional<UInt64> probe_matched_rows;
    UInt64 output_rows{};
    std::optional<UInt64> matched_output_rows;
    std::optional<UInt64> probe_time_us;

    std::optional<UInt64> estimated_probe_rows;
    std::optional<UInt64> estimated_build_rows;
    std::optional<UInt64> estimated_output_rows;

    VectorWithMemoryTracking<JoinsLogRuntimeFilter> runtime_filters;

    static std::string name() { return "JoinsLog"; }
    static ColumnsDescription getColumnsDescription();
    static NamesAndAliases getNamesAndAliases();
    void appendToBlock(MutableColumns & columns) const;

    /// Experimental: the joins of a query as one value of the `joins` column of `system.query_log`,
    /// `Array(Tuple(...))` with an element per join and the columns of `system.joins_log` that do not
    /// identify the query, see the `log_joins_to_query_log` setting.
    static DataTypePtr getQueryLogColumnType();
    static void appendToQueryLogColumn(const VectorWithMemoryTracking<JoinsLogElement> & elements, IColumn & column);

private:
    /// The columns of the join itself, from `algorithm` to the last one, starting at `columns[i]`.
    static ColumnsDescription getJoinColumnsDescription();
    void appendJoinColumns(MutableColumns & columns, size_t & i) const;
};

using JoinsLogElements = VectorWithMemoryTracking<JoinsLogElement>;

}
