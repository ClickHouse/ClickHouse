#pragma once

#include <cstddef>

namespace DB
{

/// What one execution of a plan measured at the boundary of the part parallel replicas would run, the entry of
/// `RuntimeDataflowStatisticsCache`. Kept apart from that header so that the parallel replicas protocol can carry it.
struct RuntimeDataflowStatistics
{
    /// The read parallel replicas would coordinate: they split it, so the cost model divides it by the
    /// number of replicas.
    size_t input_bytes = 0;
    /// Every other read of the same subtree. Parallel replicas do not split these - each replica runs the
    /// whole subtree, so each reads all of them. They cost the same wall-clock time either way, which is
    /// why they are kept apart from `input_bytes` rather than added to it, but they cost the cluster
    /// `num_replicas` times as much work, which is what the amplification gate weighs.
    size_t duplicated_bytes = 0;
    size_t output_bytes = 0;
    size_t total_rows_to_read = 0;
};

inline RuntimeDataflowStatistics operator+(const RuntimeDataflowStatistics & lhs, const RuntimeDataflowStatistics & rhs)
{
    return RuntimeDataflowStatistics{
        .input_bytes = lhs.input_bytes + rhs.input_bytes,
        .duplicated_bytes = lhs.duplicated_bytes + rhs.duplicated_bytes,
        .output_bytes = lhs.output_bytes + rhs.output_bytes,
        .total_rows_to_read = lhs.total_rows_to_read + rhs.total_rows_to_read,
    };
}

}
