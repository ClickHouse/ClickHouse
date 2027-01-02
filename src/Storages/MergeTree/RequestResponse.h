#pragma once

#include <algorithm>
#include <functional>
#include <optional>
#include <string_view>

#include <base/types.h>

#include <Common/StringUtils.h>

#include <IO/WriteBuffer.h>
#include <IO/ReadBuffer.h>

#include <Core/ParallelReplicasProtocolDefines.h>
#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatisticsEntry.h>
#include <Storages/MergeTree/MarkRange.h>
#include <Storages/MergeTree/RangesInDataPart.h>


namespace DB
{

/// This enum is being serialized and transferred over a network
/// You can't reorder it or add another value in the middle
enum class CoordinationMode : uint8_t
{
    Default = 0,
    /// For reading in order
    WithOrder = 1,
    ReverseOrder = 2,

    MAX = ReverseOrder,
};

/// Represents a segment [left; right]
struct PartBlockRange
{
    Int64 begin;
    Int64 end;

    bool operator==(const PartBlockRange & rhs) const
    {
        return begin == rhs.begin && end == rhs.end;
    }
};

/// ParallelReadRequest is used by remote replicas during parallel read
/// to signal an initiator that they need more marks to read.
struct ParallelReadRequest
{
    /// No default constructor, you must initialize all fields at once.

    ParallelReadRequest(
        CoordinationMode mode_,
        size_t replica_num_,
        size_t min_marks_per_request_,
        RangesInDataPartsDescription description_,
        String stream_id_)
        : mode(mode_)
        , replica_num(replica_num_)
        , min_marks_per_request(min_marks_per_request_)
        , description(std::move(description_))
        , stream_id(std::move(stream_id_))
    {
    }

    CoordinationMode mode;
    size_t replica_num;

    /// Since DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_MIN_MARKS_PER_TASK, this value is sent once in the
    /// initial announcement and the coordinator uses the announced value. Retained here for backward
    /// compatibility with older initiators that still read it from each request.
    size_t min_marks_per_request;

    /// Extension for Ordered (InOrder or ReverseOrder) mode
    /// Contains only data part names without mark ranges.
    RangesInDataPartsDescription description;

    /// Identifies the data stream for coordinator dispatch (e.g. table name, projection name).
    String stream_id;

    /// Parallel-replicas protocol version of the replica that produced this request. For network
    /// requests it is set at deserialization time on the initiator side (see
    /// `Connection::receiveParallelReadRequest`); for in-process requests from the initiator's
    /// own local plan it stays at the default `DBMS_PARALLEL_REPLICAS_PROTOCOL_VERSION` (this
    /// build always speaks the latest version with itself). NOT serialized over the wire. The
    /// coordinator uses it to decide how to degrade gracefully for requesters that pre-date a
    /// given feature (e.g. an old follower that sent a bare-table stream_id where the new
    /// coordinator only knows `#split_i` streams).
    UInt64 replica_protocol_version = DBMS_PARALLEL_REPLICAS_PROTOCOL_VERSION;

    void serialize(WriteBuffer & out, UInt64 initiator_pr_protocol_version, UInt64 initiator_tcp_protocol_version) const;
    [[nodiscard]] String describe() const;
    static ParallelReadRequest deserialize(ReadBuffer & in, UInt64 replica_pr_protocol_version);
};

/// The statistics automatic parallel replicas priced a query on when they chose to run it with parallel replicas,
/// under the key the initiator found them by. A replica stores them, so that it makes the same decision when the
/// query comes to it, instead of running it on its own once first to measure them.
struct ParallelReplicasDataflowStatistics
{
    UInt64 key = 0;
    RuntimeDataflowStatistics statistics;

    void serialize(WriteBuffer & out) const;
    void deserialize(ReadBuffer & in);
};

/// ParallelReadResponse is used by an initiator to tell
/// remote replicas about what to read during parallel reading.
/// Additionally contains information whether there are more available
/// marks to read (whether it is the last packet or not).
struct ParallelReadResponse
{
    bool finish{false};
    RangesInDataPartsDescription description;
    String stream_id;

    void serialize(WriteBuffer & out, UInt64 replica_pr_protocol_version, UInt64 replica_tcp_protocol_version) const;
    [[nodiscard]] String describe() const;
    void deserialize(ReadBuffer & in, UInt64 replica_pr_protocol_version);
};


/// Suffix appended to a parallel-replicas stream id when one table is read as several independent
/// streams (`<full table name>#split_{i}`, see `ReadFromMergeTree::spreadMarkRangesAmongStreams`).
/// Everything before it is the full name of the table the stream reads.
inline constexpr std::string_view PARALLEL_REPLICAS_STREAM_SPLIT_SUFFIX = "#split_";

/// Returns the full table name a parallel-replicas stream id refers to, i.e. the stream id with the
/// `#split_{i}` suffix stripped.
///
/// The suffix is appended after the whole (back-quoted where needed) table name, so a real suffix is
/// always the trailing `#split_` followed by decimal digits and nothing else. A quoted identifier may
/// itself contain `#split_` (a table named `t#split_1`), and such an occurrence must be kept: the
/// table is registered under its full name, so stripping there would lose the part name identity.
inline std::string_view tableNameOfParallelReplicasStream(std::string_view stream_id)
{
    const auto suffix_pos = stream_id.rfind(PARALLEL_REPLICAS_STREAM_SPLIT_SUFFIX);
    if (suffix_pos == std::string_view::npos)
        return stream_id;

    const auto split_index = stream_id.substr(suffix_pos + PARALLEL_REPLICAS_STREAM_SPLIT_SUFFIX.size());
    if (split_index.empty() || !std::all_of(split_index.begin(), split_index.end(), isNumericASCII))
        return stream_id;

    return stream_id.substr(0, suffix_pos);
}

/// The set of parts (their names) along with ranges to read which is sent back
/// to the initiator by remote replicas during parallel reading.
/// Additionally contains an identifier (replica_num) plus
/// the reading algorithm chosen (Default, InOrder or ReverseOrder).
struct InitialAllRangesAnnouncement
{
    /// No default constructor, you must initialize all fields at once.

    InitialAllRangesAnnouncement(
        CoordinationMode mode_,
        RangesInDataPartsDescription description_,
        size_t replica_num_,
        size_t mark_segment_size_,
        size_t min_marks_per_request_,
        String stream_id_,
        bool wants_analyzed_ranges_)
        : mode(mode_)
        , description(std::move(description_))
        , replica_num(replica_num_)
        , mark_segment_size(mark_segment_size_)
        , min_marks_per_request(min_marks_per_request_)
        , stream_id(std::move(stream_id_))
        , wants_analyzed_ranges(wants_analyzed_ranges_)
    {
    }

    CoordinationMode mode;
    RangesInDataPartsDescription description;
    size_t replica_num;
    size_t mark_segment_size;

    /// Since DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_MIN_MARKS_PER_TASK,
    /// this value is sent once in the initial announcement.
    /// Total number of marks the replica wants per coordinator request.
    size_t min_marks_per_request;

    /// Identifies the data stream for coordinator dispatch (e.g. table name, projection name).
    String stream_id;

    /// Since DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_ANALYZED_RANGES_REQUEST. Asks for an
    /// `InitialAllRangesAnnouncementResponse` in `Default` mode as well: a replica that skipped its own index
    /// analysis takes the analyzed ranges from it to evaluate skip indexes at read time.
    bool wants_analyzed_ranges;

    /// See the matching field on `ParallelReadRequest`. Populated at deserialization time on the
    /// initiator side, NOT serialized. Defaults to the latest version for in-process construction.
    UInt64 replica_protocol_version = DBMS_PARALLEL_REPLICAS_PROTOCOL_VERSION;

    void serialize(WriteBuffer & out, UInt64 initiator_pr_protocol_version, UInt64 initiator_tcp_protocol_version) const;
    String describe();
    static InitialAllRangesAnnouncement deserialize(ReadBuffer & i, UInt64 replica_pr_protocol_version);
};

/// InitialAllRangesAnnouncementResponse is sent by the initiator back to the announcing replica.
/// It carries the authoritative set of parts the coordinator has registered for the given stream
/// (as announced by the snapshot replica during planning). Followers use it to size their per-part
/// state to exactly the parts the stream owns, avoiding phantom consumers and tightening RPC
/// payloads. An empty `parts` list means the stream does not exist on the coordinator
/// (e.g. follower over-announced more splits than the initiator created); the follower's pool
/// for that stream should immediately mark itself finished.
///
/// The callback wraps the response in `std::optional`: `std::nullopt` means the initiator is on
/// an older protocol version and did not send a response. An engaged optional means the response
/// was received, even if `parts` is empty.
struct InitialAllRangesAnnouncementResponse
{
    RangesInDataPartsDescription parts;
    String stream_id;

    void serialize(WriteBuffer & out, UInt64 replica_pr_protocol_version, UInt64 replica_tcp_protocol_version) const;
    [[nodiscard]] String describe() const;
    static InitialAllRangesAnnouncementResponse deserialize(ReadBuffer & in, UInt64 replica_pr_protocol_version);
};


using MergeTreeAllRangesCallback = std::function<std::optional<InitialAllRangesAnnouncementResponse>(InitialAllRangesAnnouncement)>;
using MergeTreeReadTaskCallback = std::function<std::optional<ParallelReadResponse>(ParallelReadRequest)>;

}
