#include <Storages/TimeSeries/resolvePrometheusQueryTarget.h>

#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>
#include <Access/Common/RowPolicyDefs.h>
#include <Access/EnabledRowPolicies.h>
#include <Columns/ColumnConst.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>
#include <Core/Field.h>
#include <Core/Settings.h>
#include <Functions/IFunction.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <Parsers/makeASTForLogicalFunction.h>
#include <Parsers/parseQuery.h>
#include <Storages/Distributed/DistributedSettings.h>
#include <Storages/StorageDistributed.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesTagNames.h>
#include <Storages/TimeSeries/splitTimeSeriesType.h>


namespace DB
{

namespace Setting
{
    extern const SettingsMap additional_table_filters;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsBool optimize_distributed_group_by_sharding_key;
}

namespace DistributedSetting
{
    extern const DistributedSettingsBool skip_unavailable_shards;
    extern const DistributedSettingsSkipUnavailableShardsMode skip_unavailable_shards_mode;
}

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int UNEXPECTED_TABLE_ENGINE;
}

namespace
{
    bool isFunction(const ActionsDAG::Node & node, std::string_view name)
    {
        return node.type == ActionsDAG::ActionType::FUNCTION && node.function_base->getName() == name;
    }

    /// Whether the sharding key reads only `timeSeriesTagsToMap(tags)['<label>']` for labels other than `__name__`.
    /// That function normalizes the tags as TimeSeriesSink does, so all rows of a series get one key, unlike with `tags['<label>']`.
    bool isShardingKeyOfLabelValues(const ActionsDAG & sharding_key)
    {
        for (const auto & node : sharding_key.getNodes())
        {
            if (node.type == ActionsDAG::ActionType::INPUT && node.result_name != TimeSeriesColumnNames::Tags)
                return false;

            for (size_t i = 0; i < node.children.size(); ++i)
            {
                const auto & child = *node.children[i];
                if (child.type == ActionsDAG::ActionType::INPUT)
                {
                    if (!isFunction(node, "timeSeriesTagsToMap") || node.children.size() != 1)
                        return false;
                }
                else if (isFunction(child, "timeSeriesTagsToMap"))
                {
                    const auto * label = node.children.size() == 2 ? node.children[1] : nullptr;
                    bool is_label_value = i == 0 && label && isFunction(node, "arrayElement") && label->type == ActionsDAG::ActionType::COLUMN
                        && label->column->getDataColumn().getDataAt(0) != std::string_view{TimeSeriesTagNames::MetricName};
                    if (!is_label_value)
                        return false;
                }
            }
        }
        return true;
    }
}

std::optional<PrometheusQueryDistributedTarget> resolvePrometheusQueryTarget(const IStorage & storage, const ContextPtr & context)
{
    /// Checked before the engine or the metadata of the table is revealed, as `DESCRIBE TABLE` of it does. Reading checks SELECT.
    context->checkAccess(AccessType::SHOW_COLUMNS, storage.getStorageID());

    if (typeid_cast<const StorageTimeSeries *>(&storage))
        return {};

    const auto * distributed = typeid_cast<const StorageDistributed *>(&storage);
    if (!distributed)
    {
        throw Exception(
            ErrorCodes::UNEXPECTED_TABLE_ENGINE,
            "A prometheus query can be executed on a TimeSeries table or on a Distributed table over TimeSeries tables only, "
            "the engine of table {} is {}",
            storage.getStorageID().getNameForLogs(), storage.getName());
    }

    /// The shards are read by a generated cluster() call, which needs READ ON REMOTE. It is checked here as well,
    /// so that the result structure, which depends on the table, isn't revealed by DESCRIBE or CREATE TABLE AS either.
    context->getAccess()->checkAccessWithFilter(AccessType::READ, toStringSource(AccessTypeObjects::Source::REMOTE), /* filter */ "");

    PrometheusQueryDistributedTarget target;

    /// getClusterName() returns "<remote>" for ENGINE=Remote(), which is not a name we can pass to cluster().
    target.cluster_name = distributed->getClusterName();
    if (target.cluster_name == "<remote>")
        throw Exception(
            ErrorCodes::UNEXPECTED_TABLE_ENGINE,
            "A prometheus query is not supported over table {} because it has no cluster name: "
            "it requires a cluster defined in the server configuration",
            storage.getStorageID().getNameForLogs());

    target.remote_time_series_storage_id.database_name = distributed->getRemoteDatabaseName();
    target.remote_time_series_storage_id.table_name = distributed->getRemoteTableName();
    const auto & declared = distributed->getDistributedSettingsRef();
    target.skip_unavailable_shards = declared[DistributedSetting::skip_unavailable_shards].value;
    target.skip_unavailable_shards_mode = declared[DistributedSetting::skip_unavailable_shards_mode].toString();

    /// As for GROUP BY sharding_key, the data is trusted to be where its key puts it.
    const auto cluster = distributed->tryGetCluster();
    const auto * sharding_key = distributed->tryGetDeterministicShardingKeyActions();
    target.series_on_one_shard = context->getSettingsRef()[Setting::optimize_distributed_group_by_sharding_key]
        && ((cluster && cluster->getShardCount() == 1) || (sharding_key && isShardingKeyOfLabelValues(*sharding_key)));
    const auto metadata = storage.getInMemoryMetadataPtr(context, false);
    std::tie(target.timestamp_type, target.value_type) = splitTimeSeriesType(
        metadata->columns.get(TimeSeriesColumnNames::getOuterSamples(outerSamplesVersion(storage, *metadata))).type);
    return target;
}

UInt64 outerSamplesVersion(const IStorage & storage, const StorageInMemoryMetadata & metadata)
{
    if (const auto * time_series = typeid_cast<const StorageTimeSeries *>(&storage))
        return time_series->getVersion();
    /// A Distributed table has no version, so it is taken from its columns: with the `histograms` column the result has
    /// the columns of the histogram samples, as over its shard-local TimeSeries tables.
    if (metadata.columns.has(TimeSeriesColumnNames::Histograms))
        return TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS;
    return metadata.columns.has(TimeSeriesColumnNames::Samples) ? TimeSeriesVersion::MIN_WITH_SAMPLES_OUTER_COLUMN
                                                                : TimeSeriesVersion::MIN_SUPPORTED;
}

namespace
{
    /// Parsed as the planner does, as a literal true restricts nothing.
    bool isRestrictiveFilter(const String & filter, const ContextPtr & context)
    {
        if (filter.empty())
            return false;
        const auto & settings = context->getSettingsRef();
        ParserExpression parser;
        const auto ast = parseQuery(
            parser, filter.data(), filter.data() + filter.size(), "additional filter",
            settings[Setting::max_query_size], settings[Setting::max_parser_depth], settings[Setting::max_parser_backtracks]);
        bool value = false;
        return !(tryGetLiteralBool(ast.get(), value) && value);
    }

    bool hasRowPolicy(const StorageID & storage_id, const ContextPtr & context)
    {
        auto row_policy_filter
            = context->getRowPolicyFilter(storage_id.database_name, storage_id.table_name, RowPolicyFilterType::SELECT_FILTER);
        return row_policy_filter && !row_policy_filter->isAlwaysTrue();
    }

    /// Matched by the names the planner matches on: the short name in the current database, or the full name.
    bool hasRestrictiveAdditionalFilter(const StorageID & storage_id, const ContextPtr & context)
    {
        for (const auto & filter_entry : context->getSettingsRef()[Setting::additional_table_filters].value)
        {
            const auto & name_and_filter = filter_entry.safeGet<Tuple>();
            const auto & filtered_table = name_and_filter.at(0).safeGet<String>();
            bool matches = (filtered_table == storage_id.getTableName() && context->getCurrentDatabase() == storage_id.getDatabaseName())
                || filtered_table == storage_id.getFullNameNotQuoted();
            if (matches && isRestrictiveFilter(name_and_filter.at(1).safeGet<String>(), context))
                return true;
        }
        return false;
    }
}

void checkPrometheusQueryDistributedRead(const StorageID & storage_id, const ContextPtr & context)
{
    context->checkAccess(AccessType::SELECT, storage_id);

    if (hasRowPolicy(storage_id, context))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "A prometheus query is not supported on Distributed table {} while a row policy applies to it: "
            "the query reads the shard-local TimeSeries tables and the policy would not be applied",
            storage_id.getNameForLogs());

    if (hasRestrictiveAdditionalFilter(storage_id, context))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "A prometheus query is not supported on Distributed table {} with an additional_table_filters entry for it: "
            "the query reads the shard-local TimeSeries tables and the filter would not be applied",
            storage_id.getNameForLogs());
}

void checkTimeSeriesSelectorSource(const StorageID & storage_id, const ContextPtr & context)
{
    if (hasRowPolicy(storage_id, context))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Reading the target tables of TimeSeries table {} is not supported while a row policy applies to it: "
            "they are read directly and the policy would not be applied",
            storage_id.getNameForLogs());

    if (hasRestrictiveAdditionalFilter(storage_id, context))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Reading the target tables of TimeSeries table {} is not supported with an additional_table_filters entry for it: "
            "they are read directly and the filter would not be applied",
            storage_id.getNameForLogs());
}

}
