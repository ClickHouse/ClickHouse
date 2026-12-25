#pragma once

#include <Columns/ColumnString.h>
#include <Core/DistributedExecutionFormats.h>
#include <Formats/NativeWriterTypeCache.h>
#include <Processors/IInflatingTransform.h>

namespace DB
{

class ICompressionCodec;
using CompressionCodecPtr = std::shared_ptr<ICompressionCodec>;

/// Serializes and compresses data chunks into exchange packets. The send steps put one on every
/// pipeline stream in front of a sink, so this CPU work runs on all streams in parallel and the
/// sink only sends bytes. Each output chunk has one `String` column in which each row is one
/// serialized packet.
///
/// The packet of a chunk goes to the output at once, with one exception. When the stream has a column
/// of aggregation states, the packets of the chunks that have a bucket number are kept until they have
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
        SharedHeader input_header, CompressionCodecPtr codec_, const DistributedExecutionFormatsVersion & formats_, size_t max_held_state_packet_bytes_);

    String getName() const override { return "StreamingExchangeSerializingTransform"; }

protected:
    /// Makes the packet of `chunk`. The packet waits, or it leaves through `generate`.
    void consume(Chunk chunk) override;
    bool canGenerate() override;
    Chunk generate() override;
    /// The packets that still wait when the input ends.
    Chunk getRemaining() override;

private:
    /// True if the packet of `chunk` can wait for the packets that follow it.
    bool canHoldPacketOf(const Chunk & chunk) const;

    /// The chunk of all the packets that wait; empty if there are none.
    Chunk takeWaitingPackets();

    const CompressionCodecPtr codec;
    const DistributedExecutionFormatsVersion formats;
    const size_t max_held_state_packet_bytes;
    /// The input has at least one column of aggregation states.
    const bool has_state_columns;
    /// What the writer derived from the column types of this transform, for all its packets.
    NativeWriterTypeCache type_cache;
    /// The packets that wait for more packets, one for each row.
    ColumnString::MutablePtr waiting_packets;
    /// What `generate` gives next: first the packets that waited, then the packet that does not wait.
    Chunk released_packets;
    Chunk single_packet;
};

}
