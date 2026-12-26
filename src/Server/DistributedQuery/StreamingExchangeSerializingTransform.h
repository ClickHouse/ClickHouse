#pragma once

#include <Columns/ColumnString.h>
#include <Core/DistributedExecutionFormats.h>
#include <Formats/NativeWriterTypeCache.h>
#include <Processors/IInflatingTransform.h>
#include <Server/DistributedQuery/StreamingExchangeProtocol.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class ICompressionCodec;
using CompressionCodecPtr = std::shared_ptr<ICompressionCodec>;

/// Serializes and compresses data chunks into exchange packets. The send steps put one on every
/// pipeline stream in front of a sink, so this CPU work runs on all streams in parallel and the
/// sink only sends bytes. Each output chunk has one `String` column in which each row is one
/// serialized packet.
///
/// A chunk larger than `packet_target_bytes` is sent as several packets, each with a range of its
/// rows, so that a packet, not a whole chunk, is serialized at a time. A packet can be up to twice the
/// target when the sizes of its rows are not known before it is written, and a packet with one row can
/// be up to `max_packet_body_bytes`. A row that does not fit in that throws, or, for an `advisory`
/// stream whose receiver can do without the data (a runtime filter), is not sent. An advisory stream
/// carries at most one row, so a dropped row never leaves a partial state behind.
///
/// A packet goes to the output at once, with one exception. When the stream has a column of
/// aggregation states, the packets of the chunks that have a bucket number are kept until they have
/// `max_held_state_packet_bytes` bytes or the input ends, and then go out as the rows of one chunk, so
/// one write of the sink can send all of them. A packet that alone has that many bytes is not kept.
/// A packet that is not kept goes out in a chunk of its own, after the packets that wait.
///
/// A partial aggregation gives chunks with a bucket number only after it has read all its input, one
/// after another, so the kept packets have no time limit. The receiver gets a kept packet later: when
/// this stream has made `max_held_state_packet_bytes` bytes of packets or has reached the end of its
/// input. A merge that gives its result bucket by bucket gives its first rows later by that time.
///
/// A stream without a column of states is never kept, so the rows of a final result leave at once
/// also when they have a bucket number. The exception is a final result that itself has a column of
/// states, from an aggregate function with the `-State` combinator. When such a result comes bucket
/// by bucket, a kept packet waits until the next buckets come.
class StreamingExchangeSerializingTransform final : public IInflatingTransform
{
public:
    StreamingExchangeSerializingTransform(
        SharedHeader input_header,
        CompressionCodecPtr codec_,
        const DistributedExecutionFormatsVersion & formats_,
        size_t max_held_state_packet_bytes_,
        size_t max_packet_body_bytes_ = StreamingExchangeProtocol::DEFAULT_MAX_DATA_PACKET_BODY_BYTES,
        bool advisory_ = false,
        size_t packet_target_bytes_ = StreamingExchangeProtocol::TARGET_DATA_PACKET_BODY_BYTES);

    String getName() const override { return "StreamingExchangeSerializingTransform"; }

    /// Frees the rest of the input chunk when the output closes before all its packets are sent, after a `LIMIT`.
    Status prepare() override;

protected:
    /// Makes the first packet of `chunk`. The packet waits, or it leaves through `generate`.
    void consume(Chunk chunk) override;
    bool canGenerate() override;
    /// Makes the next packet of the input chunk only when the packet before it has left, so one packet,
    /// not a whole chunk, is held at a time.
    Chunk generate() override;
    /// The packets that still wait when the input ends.
    Chunk getRemaining() override;

private:
    struct RowRange
    {
        size_t start = 0;
        size_t length = 0;
    };

    /// Ranges of the same number of rows, by the in-memory size of the chunk.
    static VectorWithMemoryTracking<RowRange> splitEvenly(const Chunk & chunk, size_t target_bytes);
    /// Ranges of `range` by the size of each row, after a packet of `range` turned out too large.
    static VectorWithMemoryTracking<RowRange> splitByRowSizes(const Chunk & chunk, RowRange range, size_t target_bytes);

    /// Makes packets of the input chunk until one is ready to leave or all its rows are done.
    void makePacketsUntilReady();

    /// The next packet of the input chunk, or nothing for a dropped row.
    std::optional<Chunk> makeNextPacket();

    /// The packet with the rows of `range`, or nothing when its body would be larger than `max_body_bytes`.
    std::optional<Chunk> trySerialize(RowRange range, size_t max_body_bytes);

    /// Keeps `packet` with the packets that wait, or makes it ready to leave.
    void holdOrRelease(Chunk packet);

    /// True if the packets of the input chunk can wait for the packets that follow them.
    bool canHoldPacketsOfInput() const;

    /// The chunk of all the packets that wait; empty if there are none.
    Chunk takeWaitingPackets();

    bool hasReadyPackets() const { return !released_packets.empty() || !single_packet.empty(); }

    const CompressionCodecPtr codec;
    const DistributedExecutionFormatsVersion formats;
    const size_t max_held_state_packet_bytes;
    const size_t max_packet_body_bytes;
    const bool advisory;
    const size_t packet_target_bytes;
    /// The input has at least one column of aggregation states.
    const bool has_state_columns;
    /// What the writer derived from the column types of this transform, for all its packets.
    NativeWriterTypeCache type_cache;

    /// The input chunk, kept until all its rows are sent.
    Chunk input_chunk;
    /// The row ranges of `input_chunk` that are not sent yet, in order.
    DequeWithMemoryTracking<RowRange> pending_ranges;

    /// The packets that wait for more packets, one for each row.
    ColumnString::MutablePtr waiting_packets;
    /// What `generate` gives next: first the packets that waited, then the packet that does not wait.
    Chunk released_packets;
    Chunk single_packet;
};

}
