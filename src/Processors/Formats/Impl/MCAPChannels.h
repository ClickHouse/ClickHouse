#pragma once

#include <Processors/Formats/Impl/MCAPRecords.h>

#include <limits>

namespace DB
{

/// The position of a channel never changes.
class MCAPChannels
{
public:
    static constexpr UInt32 not_found = std::numeric_limits<UInt32>::max();

    MCAPChannels();

    /// Repeated records of one id are identical, only the first is kept.
    void addSchema(MCAPSchema schema);
    void addChannel(MCAPChannel channel);

    [[nodiscard]] bool hasSchema(UInt16 id) const { return findPosition(schema_positions, id) != not_found; }
    [[nodiscard]] UInt32 findChannel(UInt16 id) const { return findPosition(channel_positions, id); }

    [[nodiscard]] size_t size() const { return channels.size(); }
    [[nodiscard]] const MCAPChannel & getChannel(size_t position) const { return channels[position]; }
    /// Empty, with the id 0, if the channel has no schema.
    [[nodiscard]] const MCAPSchema & getSchema(size_t position) const { return schemas[schema_positions[channels[position].schema_id]]; }

private:
    using Positions = VectorWithMemoryTracking<UInt32>;

    VectorWithMemoryTracking<MCAPSchema> schemas;
    VectorWithMemoryTracking<MCAPChannel> channels;
    Positions schema_positions;
    Positions channel_positions;

    static UInt32 findPosition(const Positions & positions, UInt16 id) { return id < positions.size() ? positions[id] : not_found; }
    static void setPosition(Positions & positions, UInt16 id, size_t position);
};

}
