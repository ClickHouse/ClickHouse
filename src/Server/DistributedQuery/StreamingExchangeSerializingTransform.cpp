#include <Server/DistributedQuery/StreamingExchangeSerializingTransform.h>
#include <Server/DistributedQuery/StreamingExchangeProtocol.h>
#include <DataTypes/IDataType.h>
#include <IO/WriteBufferFromVector.h>
#include <Processors/Port.h>
#include <Processors/Transforms/AggregatingTransform.h>

#include <utility>

namespace DB
{

namespace
{

bool hasStateColumns(const Block & header)
{
    for (const auto & column : header)
        if (WhichDataType(column.type).isAggregateFunction())
            return true;
    return false;
}

}

StreamingExchangeSerializingTransform::StreamingExchangeSerializingTransform(
    SharedHeader input_header, CompressionCodecPtr codec_, const DistributedExecutionFormatsVersion & formats_, size_t max_held_state_packet_bytes_)
    : IInflatingTransform(std::move(input_header), StreamingExchangeProtocol::packetStreamHeader())
    , codec(std::move(codec_))
    , formats(formats_)
    , max_held_state_packet_bytes(max_held_state_packet_bytes_)
    , has_state_columns(hasStateColumns(getInputPort().getHeader()))
{
}

void StreamingExchangeSerializingTransform::consume(Chunk chunk)
{
    /// The packet is written straight into a column of its own, so the bytes of a packet that does
    /// not wait are not copied.
    auto packet = ColumnString::create();
    auto & chars = packet->getChars();
    size_t packet_offset = 0;
    {
        WriteBufferFromVector<ColumnString::Chars> out(chars);
        packet_offset = StreamingExchangeProtocol::writeDataPacket(chunk, getInputPort().getSharedHeader(), out, codec, formats, &type_cache);
        out.finalize();
    }
    StreamingExchangeProtocol::finishDataPacket(reinterpret_cast<char *>(chars.data()) + packet_offset, chars.size() - packet_offset);

    packet->getOffsets().push_back(chars.size());

    /// A packet that does not wait leaves in its own column, after the packets that wait.
    if (!canHoldPacketOf(chunk) || chars.size() >= max_held_state_packet_bytes)
    {
        released_packets = takeWaitingPackets();
        single_packet = Chunk(Columns{std::move(packet)}, 1);
        return;
    }

    /// Only a packet below the limit is copied, so the packets that wait have less than two limits of bytes.
    if (!waiting_packets)
        waiting_packets = ColumnString::create();
    waiting_packets->insertData(reinterpret_cast<const char *>(chars.data()), chars.size());

    if (waiting_packets->getChars().size() >= max_held_state_packet_bytes)
        released_packets = takeWaitingPackets();
}

bool StreamingExchangeSerializingTransform::canGenerate()
{
    return !released_packets.empty() || !single_packet.empty();
}

Chunk StreamingExchangeSerializingTransform::generate()
{
    if (!released_packets.empty())
        return std::exchange(released_packets, {});
    return std::exchange(single_packet, {});
}

Chunk StreamingExchangeSerializingTransform::getRemaining()
{
    return takeWaitingPackets();
}

bool StreamingExchangeSerializingTransform::canHoldPacketOf(const Chunk & chunk) const
{
    if (max_held_state_packet_bytes == 0 || !has_state_columns)
        return false;
    const auto aggregated_info = chunk.getChunkInfos().get<AggregatedChunkInfo>();
    return aggregated_info && aggregated_info->bucket_num >= 0;
}

Chunk StreamingExchangeSerializingTransform::takeWaitingPackets()
{
    if (!waiting_packets)
        return {};

    const size_t num_packets = waiting_packets->size();
    return Chunk(Columns{std::move(waiting_packets)}, num_packets);
}

}
