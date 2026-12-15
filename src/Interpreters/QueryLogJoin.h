#pragma once

#include <Columns/IColumn_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Joins.h>
#include <DataTypes/IDataType_fwd.h>
#include <base/types.h>

#include <optional>


namespace DB
{

/// One runtime filter built from the build side of a join.
struct QueryLogJoinRuntimeFilter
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

/// One join a query executed: an element of the `joins` column of `system.query_log`. The sides are the
/// physical ones: the probe side is the one streamed through the join, the build side is the one the
/// join keeps, for a hash join in its hash table.
struct QueryLogJoin
{
    /// The same numbering as `system.processors_profile_log.plan_step`.
    UInt64 plan_step{};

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

    VectorWithMemoryTracking<QueryLogJoinRuntimeFilter> runtime_filters;

    /// The type of the `joins` column, `Array(Tuple(...))` with an element per join.
    static DataTypePtr getColumnType();
    /// The description of the `joins` column, with the description of every element of the tuple.
    static String getColumnDescription();
    /// Appends the joins of one query as one value of the `joins` column.
    static void appendToColumn(const VectorWithMemoryTracking<QueryLogJoin> & joins, IColumn & column);
};

using QueryLogJoins = VectorWithMemoryTracking<QueryLogJoin>;

}
