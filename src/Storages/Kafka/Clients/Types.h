#pragma once

#include <Common/StringWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <array>
#include <optional>
#include <vector>

namespace DB::Kafka
{

/// Owned bytes besides the fields of a record: a SASL token, the metadata or the assignment of a member
/// of a group, a batch that is compressed to be sent. They are raw bytes, and `String` is the pragmatic
/// container for them: they are made from and passed to what takes a `String`. The limit of the memory is
/// asked for them as they are read out of a message, see `Protocol::Reader::readUTF8`.
using Bytes = String;

/// The bytes of a record: a key, a value, the key or the value of a header.
///
/// They are as long as the one who has written the record wanted, and a response has as many of them as
/// fit into it. A copy of them out of what a broker has sent is refused by the limit of the memory of the
/// one who reads: the allocation of a plain `String` is only counted, see `StringWithMemoryTracking`.
/// A table reads them through a buffer or appends them to a column, and writes them out of the bytes of
/// a formatted row, so the type adds no copy. Only the description of a message that was not parsed (the
/// dead letter queue) copies them into a `String`.
using RecordBytes = StringWithMemoryTracking;

/// Kafka topic UUID (RFC 4122 byte order). Used by Metadata v10+ and Fetch v13+.
struct TopicID
{
    std::array<UInt8, 16> data{};

    bool operator==(const TopicID &) const = default;
    [[nodiscard]] bool isZero() const { return *this == TopicID{}; }

    /// Hyphenated lowercase hex: 8-4-4-4-12.
    [[nodiscard]] String toString() const;
};

struct TopicPartition
{
    String topic;
    Int32 partition = 0;

    auto operator<=>(const TopicPartition &) const = default;
};

struct TopicPartitionOffset
{
    String topic;
    Int32 partition = 0;
    Int64 offset = 0;
    /// Leader epoch of the committed offset, -1 when unknown. Carried through
    /// OffsetCommit/OffsetFetch for KIP-320 fencing; safe to leave at -1.
    Int32 leader_epoch = -1;
    /// Optional commit metadata stored broker-side next to the offset.
    std::optional<String> metadata;

    [[nodiscard]] TopicPartition topicPartition() const { return {topic, partition}; }
};

/// What to do when there is no committed offset for a partition, or it is out of range.
enum class OffsetResetPolicy : UInt8
{
    Earliest,
    Latest,
    /// Report an error and do not consume the partition.
    Error,
};

struct RecordHeader
{
    RecordBytes key;
    std::optional<RecordBytes> value;

    bool operator==(const RecordHeader &) const = default;
};

/// One consumed record. Offsets/timestamps are absolute (already combined with
/// the batch base values).
struct Record
{
    Int64 offset = 0;
    /// Milliseconds since epoch. Meaning depends on the topic's timestamp type
    /// (CreateTime or LogAppendTime).
    Int64 timestamp_ms = -1;
    std::optional<RecordBytes> key;
    std::optional<RecordBytes> value;
    /// As many as the one who has written the record wanted, see `Protocol::RecordBatch::records`.
    VectorWithMemoryTracking<RecordHeader> headers;

    bool operator==(const Record &) const = default;
};

/// Compression codec for produced batches. Values match the wire encoding
/// (record-batch attributes bits 0-2) and Protocol::CompressionType.
enum class Compression : UInt8
{
    None = 0,
    Gzip = 1,
    Snappy = 2,
    Lz4 = 3,
    Zstd = 4,
};

/// Target of a ListOffsets query.
class OffsetSpec
{
public:
    static OffsetSpec earliest() { return OffsetSpec{-2}; }
    static OffsetSpec latest() { return OffsetSpec{-1}; }
    /// First offset with timestamp >= t (milliseconds since epoch).
    static OffsetSpec forTimestamp(Int64 timestamp_ms) { return OffsetSpec{timestamp_ms}; }

    /// The raw value sent in ListOffsetsRequest.timestamp.
    [[nodiscard]] Int64 wireTimestamp() const { return wire_timestamp; }

private:
    explicit OffsetSpec(Int64 wire_timestamp_) : wire_timestamp(wire_timestamp_) { }
    Int64 wire_timestamp;
};

}
