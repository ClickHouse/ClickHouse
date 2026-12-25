#include <Processors/Formats/Impl/MCAPChannels.h>

#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

MCAPChannels::MCAPChannels()
{
    addSchema({});
}

void MCAPChannels::addSchema(MCAPSchema schema)
{
    if (hasSchema(schema.id))
        return;

    setPosition(schema_positions, schema.id, schemas.size());
    schemas.push_back(std::move(schema));
}

void MCAPChannels::addChannel(MCAPChannel channel)
{
    if (findChannel(channel.id) != not_found)
        return;

    if (!hasSchema(channel.schema_id))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "MCAP channel {} refers to the schema {}, which is not defined before it", channel.id, channel.schema_id);

    setPosition(channel_positions, channel.id, channels.size());
    channels.push_back(std::move(channel));
}

void MCAPChannels::setPosition(Positions & positions, UInt16 id, size_t position)
{
    if (id >= positions.size())
        positions.resize(static_cast<size_t>(id) + 1, not_found);
    positions[id] = static_cast<UInt32>(position);
}

}
