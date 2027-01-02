#include <Storages/TimeSeries/createTimeSeriesInnerTable.h>

#include <Interpreters/Context.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTViewTargets.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <boost/algorithm/string.hpp>
#include <base/EnumReflection.h>

namespace DB
{

namespace
{
    /// Generates a CREATE TABLE query for an inner table.
    boost::intrusive_ptr<ASTCreateQuery> getInnerTableCreateQuery(
        ViewTarget::Kind inner_table_kind,
        const UUID & inner_table_uuid,
        const ASTColumns & inner_columns,
        boost::intrusive_ptr<ASTStorage> inner_storage_def,
        const StorageID & time_series_storage_id,
        UInt64 version)
    {
        auto manual_create_query = make_intrusive<ASTCreateQuery>();

        manual_create_query->setDatabase(time_series_storage_id.getDatabaseName());
        manual_create_query->setTable(getTimeSeriesInnerTableName(inner_table_kind, time_series_storage_id, version));
        manual_create_query->uuid = inner_table_uuid;
        manual_create_query->has_uuid = inner_table_uuid != UUIDHelpers::Nil;

        manual_create_query->set(manual_create_query->columns_list, inner_columns.clone());

        if (inner_storage_def)
            manual_create_query->set(manual_create_query->storage, inner_storage_def->clone());

        return manual_create_query;
    }
}


void createTimeSeriesInnerTable(
    ViewTarget::Kind inner_table_kind,
    const UUID & inner_table_uuid,
    const ASTColumns & inner_columns,
    boost::intrusive_ptr<ASTStorage> inner_storage_def,
    const StorageID & time_series_storage_id,
    UInt64 version,
    ContextPtr context,
    bool is_restore_from_backup)
{
    auto create_context = Context::createCopy(context);
    /// `createCopy` does not copy the parent table.
    if (auto parent_table = context->getParentTable())
        create_context->setParentTable(*parent_table);
    /// The generated codecs of the samples and recent samples tables are declared for the elements
    /// of the tuples in the `samples` column (subcolumn codecs) independently of the query settings.
    if ((inner_table_kind == ViewTarget::Samples) || (inner_table_kind == ViewTarget::RecentSamples))
        create_context->setSetting("enable_subcolumn_codecs", true);

    /// The engines of the inner tables are the engines of the definition of the `TimeSeries` table: all inner tables
    /// have the same replication type, see `normalizeTimeSeriesDefinition`. They are not replaced.
    create_context->setSetting("replace_replicated_merge_tree_with_simple_replicated_merge_tree", false);

    auto manual_create_query = getInnerTableCreateQuery(
        inner_table_kind, inner_table_uuid, inner_columns,
        std::move(inner_storage_def), time_series_storage_id, version);

    InterpreterCreateQuery create_interpreter(manual_create_query, create_context);
    create_interpreter.setInternal(true);
    /// The inner definition comes from the backup too, so it is restored like the table itself.
    create_interpreter.setIsRestoreFromBackup(is_restore_from_backup);
    create_interpreter.execute();
}


String getTimeSeriesInnerTableName(ViewTarget::Kind inner_table_kind, const StorageID & time_series_storage_id, UInt64 version)
{
    if ((inner_table_kind == ViewTarget::MetricFamilies) && (version < TimeSeriesVersion::MIN_WITH_METRIC_FAMILIES_TARGET_NAME))
        return getTimeSeriesInnerTableName("metrics", time_series_storage_id);

    String kind_str{magic_enum::enum_name(inner_table_kind)};
    boost::algorithm::to_lower(kind_str);
    return getTimeSeriesInnerTableName(kind_str, time_series_storage_id);
}

String getTimeSeriesInnerTableName(std::string_view inner_table_kind, const StorageID & time_series_storage_id)
{
    if (time_series_storage_id.hasUUID())
        return fmt::format(".inner_id.{}.{}", inner_table_kind, time_series_storage_id.uuid);
    else
        return fmt::format(".inner.{}.{}", inner_table_kind, time_series_storage_id.table_name);
}
}
