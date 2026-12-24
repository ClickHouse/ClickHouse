#pragma once

namespace DB
{

/// Versions of the parallel replicas coordination protocol (read requests and announcements).
static constexpr auto DBMS_MIN_SUPPORTED_PARALLEL_REPLICAS_PROTOCOL_VERSION = 3;
static constexpr auto DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_MARK_SEGMENT_SIZE_FIELD = 4;
static constexpr auto DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_PROJECTION = 5;
static constexpr auto DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_MIN_MARKS_PER_TASK = 6;
static constexpr auto DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_STREAM_ID = 7;
static constexpr auto DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_ANNOUNCEMENT_RESPONSE = 8;
static constexpr auto DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_ANALYZED_RANGES_REQUEST = 9;
/// The initiator sends the dataflow statistics automatic parallel replicas decided on, `Protocol::Client::DataflowStatistics`.
static constexpr auto DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_DATAFLOW_STATISTICS = 10;
static constexpr auto DBMS_PARALLEL_REPLICAS_PROTOCOL_VERSION = 10;

/// The version of the marks in the read buckets that the tasks of a distributed plan carry. Fixed, so a bump of
/// `DBMS_PARALLEL_REPLICAS_PROTOCOL_VERSION` does not change them. Before raising it, see the rules above
/// `DBMS_QUERY_PLAN_SERIALIZATION_VERSION` in `ProtocolDefines.h`.
static constexpr auto DBMS_DISTRIBUTED_PLAN_READ_BUCKET_MARKS_VERSION = 9;
static_assert(DBMS_DISTRIBUTED_PLAN_READ_BUCKET_MARKS_VERSION <= DBMS_PARALLEL_REPLICAS_PROTOCOL_VERSION);

}
