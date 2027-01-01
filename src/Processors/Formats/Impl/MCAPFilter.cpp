#include <Processors/Formats/Impl/MCAPFilter.h>

#include <Common/Exception.h>
#include <Core/Block.h>
#include <DataTypes/Utils.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatSettings.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/Formats/Impl/MCAPColumns.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/VirtualColumnUtils.h>

#include <algorithm>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// The id of a channel has two bytes.
static constexpr size_t max_channels = std::numeric_limits<UInt16>::max() + 1;

MCAPFilter::MCAPFilter(
    const Block & header, const MCAPChannels & channels_, const FormatSettings & format_settings, FormatFilterInfo * filter_info)
    : channels(channels_)
    , topic(format_settings.mcap.topic)
    , cast_settings(getMCAPCastSettings(format_settings))
    , channel_states(max_channels)
{
    if (!filter_info || !filter_info->filter_actions_dag)
        return;

    initKeyCondition(header, *filter_info);
    initChannelCondition(*filter_info);
}

void MCAPFilter::initChannelCondition(const FormatFilterInfo & filter_info)
{
    const auto context = filter_info.context.lock();
    if (!context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Context has expired");

    Block channel_columns;
    for (const auto & input : filter_info.filter_actions_dag->getRequiredColumns())
    {
        const auto column = tryGetMCAPColumn(input.name);
        if (column && isMCAPChannelColumn(*column) && canBeSafelyCast(getMCAPColumn(*column).type, input.type))
            channel_columns.insert({input.type->createColumn(), input.type, input.name});
    }
    if (channel_columns.empty())
        return;

    auto dag = VirtualColumnUtils::splitFilterDagForAllowedInputs(
        filter_info.filter_actions_dag->getOutputs().front(), &channel_columns, context);
    if (dag && VirtualColumnUtils::buildSetsForDAG(*dag, context))
        channel_condition = std::make_shared<const ExpressionActions>(std::move(*dag), ExpressionActionsSettings(context));
}

void MCAPFilter::initKeyCondition(const Block & header, FormatFilterInfo & filter_info)
{
    filter_info.initKeyConditionOnce(header);
    const auto & condition = filter_info.key_condition;
    const auto & [log_time_name, log_time_type] = getMCAPColumn(MCAPColumn::LogTime);
    const auto * log_time = header.findByName(log_time_name);
    /// The condition gets the times of a chunk in the type of the format.
    if (!condition || condition->alwaysUnknownOrTrue() || !log_time || !log_time->type->equals(*log_time_type))
        return;

    key_condition = condition;
    log_time_key = header.getPositionByName(log_time_name);
    /// The keys are the columns of the header and then the additional columns.
    key_types = header.getDataTypes();
    for (const auto & column : filter_info.additional_columns)
        key_types.push_back(column.type);
}

bool MCAPFilter::checkChannel(size_t position) const
{
    const bool is_needed
        = (topic.empty() || std::string_view(channels.getChannel(position).topic) == topic) && checkChannelCondition(position);
    channel_states[position].store(is_needed ? ChannelState::Needed : ChannelState::NotNeeded, std::memory_order_relaxed);
    return is_needed;
}

bool MCAPFilter::checkChannelCondition(size_t position) const
{
    if (!channel_condition)
        return true;

    const auto position_u32 = static_cast<UInt32>(position);
    Block block;
    for (const auto & input : channel_condition->getRequiredColumnsWithTypes())
    {
        const MCAPColumn source = *tryGetMCAPColumn(input.name);
        ColumnWithTypeAndName column(createMCAPChannelColumn(source, channels, {&position_u32, 1}), getMCAPColumn(source).type, input.name);
        castColumnToRequestedType(column, input.type, cast_settings);
        block.insert(std::move(column));
    }

    size_t num_rows = 1;
    channel_condition->execute(block, num_rows);
    return block.getByName(channel_condition->getActionsDAG().getOutputs().front()->result_name).column->getBool(0);
}

bool MCAPFilter::canHaveNeededTimes(const MCAPChunkIndex & chunk) const
{
    if (!key_condition)
        return true;

    Hyperrectangle ranges(key_types.size(), Range::createWholeUniverse());
    ranges[log_time_key] = Range(
        FieldRef(DecimalField<DateTime64>(mcapTimeToDateTime64(chunk.message_start_time), 9)), true,
        FieldRef(DecimalField<DateTime64>(mcapTimeToDateTime64(chunk.message_end_time), 9)), true);
    return key_condition->checkInHyperrectangle(ranges, key_types).can_be_true;
}

bool MCAPFilter::isChunkNeeded(const MCAPChunkIndex & chunk, const MCAPStatistics & statistics) const
{
    if (!canHaveNeededTimes(chunk))
        return false;

    /// The channels of the chunk are not known if the writer did not write the message indexes.
    return chunk.channel_ids.empty() || std::ranges::any_of(chunk.channel_ids, [&](UInt16 id)
    {
        return statistics.canHaveMessages(id) && isChannelNeeded(channels.findChannel(id));
    });
}

}
