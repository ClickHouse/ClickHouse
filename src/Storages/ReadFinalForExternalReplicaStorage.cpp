#include <Storages/ReadFinalForExternalReplicaStorage.h>

#if USE_MYSQL || USE_LIBPQXX

#include <Common/CurrentThread.h>
#include <Common/quoteString.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <Planner/AnalyzeExpression.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTIdentifier.h>
#include <Processors/Transforms/FilterTransform.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Storages/StorageSnapshot.h>


namespace DB
{
namespace Setting
{
    extern const SettingsSeconds lock_acquire_timeout;
}

namespace ErrorCodes
{
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int TYPE_MISMATCH;
}

namespace
{

const auto physical_with_subcolumns = GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns();

void checkNestedStorageColumn(const StorageMetadataPtr & metadata, const StoragePtr & storage, const NameAndTypePair & expected)
{
    const auto & columns = metadata->getColumns();
    /// The same lookup as the nested read's `StorageSnapshot::tryGetSampleColumn`.
    const auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, expected.name);
    if (!column || !columns.hasPhysical(column->getNameInStorage()))
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
            "There is no stored column {} in table {}, which is read as the nested table of a MaterializedPostgreSQL table",
            backQuote(expected.name), storage->getStorageID().getNameForLogs());

    if (column->getNameInStorage() != expected.getNameInStorage())
        throw Exception(ErrorCodes::TYPE_MISMATCH,
            "Column {} of table {}, which is read as the nested table of a MaterializedPostgreSQL table, is read from its column {}, "
            "but it must be read from column {}",
            backQuote(expected.name), storage->getStorageID().getNameForLogs(),
            backQuote(column->getNameInStorage()), backQuote(expected.getNameInStorage()));

    /// `equals` ignores the time zone of `DateTime` and `DateTime64`, the name does not.
    if (column->type->getName() != expected.type->getName())
        throw Exception(ErrorCodes::TYPE_MISMATCH,
            "Column {} of table {}, which is read as the nested table of a MaterializedPostgreSQL table, has type {}, but it must be {}",
            backQuote(expected.name), storage->getStorageID().getNameForLogs(), column->type->getName(), expected.type->getName());
}

}

bool needRewriteQueryWithFinalForStorage(const Names & column_names, const StoragePtr & storage)
{
    const auto metadata = storage->getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    checkNestedStorageColumn(metadata, storage, {"_version", make_intrusive<DataTypeUInt64>()});
    return std::find(column_names.begin(), column_names.end(), "_version") == column_names.end();
}

void readFinalFromNestedStorage(
    QueryPlan & query_plan,
    StoragePtr nested_storage,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum processed_stage,
    size_t max_block_size,
    size_t num_streams)
{
    NameSet column_names_set = NameSet(column_names.begin(), column_names.end());
    auto lock = nested_storage->lockForShare(context->getCurrentQueryId(), context->getSettingsRef()[Setting::lock_acquire_timeout]);
    const auto nested_metadata = nested_storage->getInMemoryMetadataPtr(context, false);

    checkNestedStorageColumn(nested_metadata, nested_storage, {"_sign", make_intrusive<DataTypeInt8>()});
    checkNestedStorageColumn(nested_metadata, nested_storage, {"_version", make_intrusive<DataTypeUInt64>()});
    for (const auto & column_name : column_names)
    {
        if (auto column = storage_snapshot->tryGetColumn(physical_with_subcolumns, column_name))
            checkNestedStorageColumn(nested_metadata, nested_storage, *column);
    }
    const String sign_column_name = "_sign";

    String filter_column_name;
    Names require_columns_name = column_names;
    ASTPtr expressions = make_intrusive<ASTExpressionList>();

    /// The sign filter hides the deleted rows and must be applied to every read, including one that
    /// requests the sign column itself. In particular, a query that needs no particular column (such as
    /// `SELECT count()`) reads the cheapest column of the nested table - which is the one-byte sign
    /// column - so skipping the filter whenever the sign column is requested would count every deleted
    /// row.
    if (!column_names_set.contains(sign_column_name))
        require_columns_name.emplace_back(sign_column_name);

    const auto & sign_column_identifier = make_intrusive<ASTIdentifier>(sign_column_name);
    const auto & fetch_sign_value = make_intrusive<ASTLiteral>(Field(static_cast<Int8>(1)));

    expressions->children.emplace_back(makeASTOperator("equals", sign_column_identifier, fetch_sign_value));
    filter_column_name = expressions->children.back()->getColumnName();

    auto nested_snapshot = nested_storage->getStorageSnapshot(nested_metadata, context);
    nested_storage->read(
        query_plan, require_columns_name, nested_snapshot, query_info, context, processed_stage, max_block_size, num_streams);

    if (!query_plan.isInitialized())
    {
        InterpreterSelectQuery::addEmptySourceToQueryPlan(
            query_plan, nested_snapshot->getSampleBlockForColumns(require_columns_name), query_info);
        return;
    }

    query_plan.addTableLock(lock);
    query_plan.addStorageHolder(nested_storage);

    if (!expressions->children.empty())
    {
        const auto & header = query_plan.getCurrentHeader();
        auto actions = analyzeExpressionToActionsDAG(expressions, header->getNamesAndTypesList(), context, true, false);

        auto step = std::make_unique<FilterStep>(
            query_plan.getCurrentHeader(),
            std::move(actions),
            filter_column_name,
            false);

        step->setStepDescription("Filter columns");
        query_plan.addStep(std::move(step));
    }
}
}

#endif
