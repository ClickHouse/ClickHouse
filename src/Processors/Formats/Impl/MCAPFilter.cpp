#include <Processors/Formats/Impl/MCAPFilter.h>

#include <Columns/ColumnsNumber.h>
#include <Columns/FilterDescription.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Core/Block.h>
#include <DataTypes/Utils.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatSettings.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/Formats/Impl/MCAPColumns.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/VirtualColumnUtils.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

MCAPFilter::MCAPFilter(const Block & header, const FormatSettings & format_settings, FormatFilterInfo * filter_info)
    : topic(format_settings.mcap.topic)
    , cast_settings(getMCAPCastSettings(format_settings))
{
    if (!format_settings.mcap.filter_push_down || !filter_info || !filter_info->filter_actions_dag)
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
        /// A channel can have no messages, and then its value that has no form in another type is not an error of the query.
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
    if (!condition || condition->alwaysUnknownOrTrue())
        return;

    const auto & [log_time_name, log_time_type] = getMCAPColumn(MCAPColumn::LogTime);
    DataTypes types(condition->getNumKeyColumns());
    bool has_log_time = false;
    for (const auto & [name, position] : condition->getKeyColumns())
    {
        const auto * column = header.findByName(name);
        if (!column)
            column = filter_info.additional_columns.findByName(name);
        if (!column)
            return;

        types[position] = column->type;
        /// The condition gets the times of a chunk in the type of the format.
        if (name == log_time_name && column->type->equals(*log_time_type))
        {
            log_time_key = position;
            has_log_time = true;
        }
    }
    if (!has_log_time)
        return;

    key_types = std::move(types);
    key_condition = condition;
}

void MCAPFilter::checkNewChannels(const MCAPChannels & channels)
{
    VectorWithMemoryTracking<UInt32> positions;
    for (size_t i = allowed_channels.size(); i < channels.size(); ++i)
    {
        const bool has_topic = topic.empty() || std::string_view(channels.getChannel(i).topic) == topic;
        allowed_channels.push_back(has_topic);
        if (has_topic)
            positions.push_back(static_cast<UInt32>(i));
    }
    if (!channel_condition || positions.empty())
        return;

    Block block;
    for (const auto & input : channel_condition->getRequiredColumnsWithTypes())
    {
        const MCAPColumn source = *tryGetMCAPColumn(input.name);
        ColumnWithTypeAndName column(createMCAPChannelColumn(source, channels, positions), getMCAPColumn(source).type, input.name);
        castColumnToRequestedType(column, input.type, cast_settings);
        block.insert(std::move(column));
    }

    size_t num_channels = positions.size();
    channel_condition->execute(block, num_channels);
    const auto & result = block.getByName(channel_condition->getActionsDAG().getOutputs().front()->result_name).column;
    const ColumnPtr mask = FilterDescription::preprocessFilterColumn(result);
    const auto & mask_data = assert_cast<const ColumnUInt8 &>(*mask).getData();
    for (size_t i = 0; i < num_channels; ++i)
        allowed_channels[positions[i]] = mask_data[i] != 0;
}

bool MCAPFilter::isChunkNeeded(const MCAPChunkIndex & chunk, const MCAPChannels & channels) const
{
    /// The channels of the chunk are not known if the writer did not write the message indexes.
    const bool has_channel = chunk.channel_ids.empty() || std::ranges::any_of(chunk.channel_ids, [&](UInt16 id)
    {
        return allowed_channels[channels.findChannel(id)];
    });
    if (!has_channel || !key_condition)
        return has_channel;

    Hyperrectangle ranges(key_types.size(), Range::createWholeUniverse());
    ranges[log_time_key] = Range(
        FieldRef(DecimalField<DateTime64>(mcapTimeToDateTime64(chunk.message_start_time), 9)), true,
        FieldRef(DecimalField<DateTime64>(mcapTimeToDateTime64(chunk.message_end_time), 9)), true);
    return key_condition->checkInHyperrectangle(ranges, key_types).can_be_true;
}

}
