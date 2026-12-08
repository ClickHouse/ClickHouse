#include <Storages/MergeTree/checkProjectionContents.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Common/CurrentThread.h>
#include <Common/SipHash.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/misc.h>
#include <Interpreters/sortBlock.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/MergeTreeSequentialSource.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Storages/ProjectionsDescription.h>
#include <Storages/StorageSnapshot.h>


namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 check_query_verify_projection_max_aggregate_groups;
}

namespace ErrorCodes
{
    extern const int BROKEN_PROJECTION;
}

namespace
{

/// An order-independent digest of a multiset of rows.
struct RowsDigest
{
    size_t rows = 0;
    UInt128 sum = 0;

    bool operator==(const RowsDigest & other) const { return rows == other.rows && sum == other.sum; }
};

/// Whether the values of a type can hold floating-point numbers.
bool hasFloatingPoint(const DataTypePtr & type)
{
    const auto nested = removeLowCardinalityAndNullable(type);
    if (isFloat(nested))
        return true;
    if (const auto * array = typeid_cast<const DataTypeArray *>(nested.get()))
        return hasFloatingPoint(array->getNestedType());
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(nested.get()))
        return std::ranges::any_of(tuple->getElements(), [](const DataTypePtr & element) { return hasFloatingPoint(element); });
    if (const auto * map = typeid_cast<const DataTypeMap *>(nested.get()))
        return hasFloatingPoint(map->getNestedType());
    /// The types of the values of these types are not known in advance.
    const WhichDataType which(nested);
    return which.isVariant() || which.isDynamic() || which.isObject();
}

/// The digest of the rows of one projection, calculated from blocks of the projection part or of its calculation.
/// The blocks of an aggregate projection can hold several rows for one key, so they are merged by the key, as the
/// writer of a projection part merges them, and the states are finalized before the rows are hashed. The results of the
/// aggregate functions which can hold floating-point numbers depend on the order of the rows, which differs between the
/// projection part and the calculation, so they are not hashed: they are kept, sorted by the key, to be compared with a
/// tolerance, see `equalUpToRounding`.
class ProjectionDigest
{
public:
    ProjectionDigest(const ProjectionDescription & projection_, Names column_names_)
        : projection(projection_), column_names(std::move(column_names_))
    {
    }

    void add(Block block)
    {
        if (block.rows() == 0)
            return;

        if (projection.type != ProjectionDescription::Type::Aggregate)
        {
            addRows(block, column_names);
            return;
        }

        pending_rows += block.rows();
        pending.push_back(std::move(block));
        /// Merge the pending blocks once they outgrow the merged groups, so the memory stays proportional to the groups.
        /// A merge sorts the merged groups and the pending rows, at most twice the pending rows, so every pending row costs
        /// O(log) amortized. If the number of groups keeps growing (unique keys), the threshold doubles with every merge;
        /// if it stops growing, the threshold stays, so the pending partial states do not grow with the input.
        if (pending_rows >= std::max<size_t>(merge_threshold, merged.rows()))
            mergePending();
    }

    RowsDigest finish()
    {
        if (projection.type == ProjectionDescription::Type::Aggregate)
        {
            mergePending();
            if (merged.rows() != 0)
            {
                Names exact_columns;
                for (const auto & name : column_names)
                {
                    auto & column = merged.getByName(name);
                    if (typeid_cast<const ColumnAggregateFunction *>(column.column.get()))
                    {
                        column.column = ColumnAggregateFunction::convertToValues(IColumn::mutate(std::move(column.column)));
                        column.type = assert_cast<const DataTypeAggregateFunction &>(*column.type).getReturnType();
                        if (hasFloatingPoint(column.type))
                        {
                            inexact_columns.push_back(name);
                            continue;
                        }
                    }
                    exact_columns.push_back(name);
                }
                addRows(merged, exact_columns);
            }
        }
        return digest;
    }

    /// The finalized groups of an aggregate projection, sorted by the key. Empty for a normal projection.
    [[nodiscard]] const Block & getFinalized() const { return merged; }
    /// The results of the aggregate functions which are not in the digest, see `finish`.
    [[nodiscard]] const Names & getInexactColumns() const { return inexact_columns; }

private:
    void addRows(const Block & block, const Names & names)
    {
        std::vector<ColumnPtr> columns;
        columns.reserve(names.size());
        for (const auto & name : names)
            columns.push_back(block.getByName(name).column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality());

        for (size_t row = 0; row < block.rows(); ++row)
        {
            SipHash hash;
            for (const auto & column : columns)
                column->updateHashWithValue(row, hash);
            digest.sum += hash.get128();
        }
        digest.rows += block.rows();
    }

    void mergePending()
    {
        if (pending.empty())
            return;

        if (merged.rows() != 0)
            pending.push_back(std::move(merged));

        Block block = concatenateBlocks(pending);
        pending.clear();
        pending_rows = 0;

        SortDescription sort_description;
        for (const auto & column_name : projection.metadata->getSortingKeyColumns())
            sort_description.emplace_back(column_name, 1, 1);

        /// Without a key, the merging algorithm keeps every row as its own group, so the states are merged into one row here.
        /// The writer of a projection part never meets this case, because it calculates one row from a block.
        if (sort_description.empty())
        {
            merged = mergeIntoOneRow(block);
            return;
        }

        IColumn::Permutation permutation;
        stableGetPermutation(block, sort_description, permutation);
        IColumn::Permutation * permutation_ptr = &permutation;

        MergeTreeData::MergingParams merging_params;
        merging_params.mode = MergeTreeData::MergingParams::Aggregating;
        merged = MergeTreeDataWriter::mergeBlock(
            std::move(block), projection.metadata, std::move(sort_description), permutation_ptr, merging_params);
    }

    static Block mergeIntoOneRow(const Block & block)
    {
        MutableColumns columns = block.cloneEmptyColumns();
        for (size_t i = 0; i < columns.size(); ++i)
        {
            const auto & source = *block.getByPosition(i).column;
            if (auto * states = typeid_cast<ColumnAggregateFunction *>(columns[i].get()))
            {
                states->insertDefault();
                for (size_t row = 0; row < source.size(); ++row)
                    states->insertMergeFrom(source, row);
            }
            else
            {
                columns[i]->insertFrom(source, 0);
            }
        }
        return block.cloneWithColumns(std::move(columns));
    }

    static constexpr size_t merge_threshold = 65536;

    const ProjectionDescription & projection;
    Names column_names;
    RowsDigest digest;
    Names inexact_columns;

    Blocks pending;
    size_t pending_rows = 0;
    Block merged;
};

/// Whether the results of the aggregate functions which can hold floating-point numbers are equal up to rounding, in two
/// finalized aggregate projections whose keys and other results are equal, so their groups are in the same order.
bool equalUpToRounding(const Block & left, const Block & right, const Names & columns)
{
    if (left.rows() != right.rows())
        return false;

    for (const auto & name : columns)
    {
        const auto & left_column = left.getByName(name);
        const auto & right_column = *right.getByName(name).column;
        const auto type = removeNullable(left_column.type);

        if (!isFloat(type))
        {
            /// A composite value with floating-point numbers inside, which are compared as they are.
            for (size_t row = 0; row < left.rows(); ++row)
                if (left_column.column->compareAt(row, row, right_column, 1) != 0)
                    return false;
            continue;
        }

        /// The relative difference which rounding can explain: a sum over the values in another order differs in the last bits.
        const double tolerance = type->getSizeOfValueInMemory() < sizeof(Float64) ? 1e-3 : 1e-9;
        for (size_t row = 0; row < left.rows(); ++row)
        {
            const bool left_null = left_column.column->isNullAt(row);
            const bool right_null = right_column.isNullAt(row);
            if (left_null || right_null)
            {
                if (left_null != right_null)
                    return false;
                continue;
            }

            const Float64 left_value = left_column.column->getFloat64(row);
            const Float64 right_value = right_column.getFloat64(row);
            if (left_value == right_value || (std::isnan(left_value) && std::isnan(right_value)))
                continue;
            if (!(std::abs(left_value - right_value) <= tolerance * std::max(std::abs(left_value), std::abs(right_value))))
                return false;
        }
    }
    return true;
}

void throwIfQueryKilled(const ContextPtr & context)
{
    if (auto process_list_element = context->getProcessListElement())
        process_list_element->throwIfKilled();
}

/// Reads the columns of a part as they are stored, which is what the projection parts of the part were calculated from. So no
/// patch parts and no mutations are applied on the fly: they are in neither the part nor its projection parts. The columns which
/// projections use cannot be renamed, see `MergeTreeData::checkAlterIsPossible`.
/// The pipeline belongs to the process of the query, so `KILL QUERY` and the time limits of the query stop it.
QueryPipeline readPart(
    const MergeTreeData & storage,
    const StorageMetadataPtr & metadata,
    const MergeTreeData::DataPartPtr & part,
    Names columns,
    const ContextPtr & context)
{
    QueryPipeline pipeline(createMergeTreeSequentialSource(
        MergeTreeSequentialSourceType::Merge,
        storage,
        std::make_shared<StorageSnapshot>(storage, metadata),
        RangesInDataPart(part),
        std::make_shared<AlterConversions>(),
        /*merged_part_offsets=*/ nullptr,
        std::move(columns),
        /*mark_ranges=*/ std::nullopt,
        /*filtered_rows_count=*/ nullptr,
        /*apply_deleted_mask=*/ false,
        /*read_with_direct_io=*/ false,
        /*allow_remote_fs_prefetch=*/ false));
    pipeline.setProcessListElement(context->getProcessListElement());
    return pipeline;
}

/// Returns why the query of a projection cannot be calculated again with the same result, or an empty optional if it can.
/// The projection part keeps the result of one calculation of such a query, and the check calculates another one.
/// - A function which can return different results for the same arguments, for example `rand`, `now` or `dictGet`.
///   A function which is not found is treated as such too, because it is not known what it calculates.
/// - A subquery or a table on the right side of `IN`, whose contents can change independently of the part.
std::optional<String> findNonRepeatableExpression(const IAST & ast, const ContextPtr & context)
{
    if (ast.as<ASTSubquery>() || ast.as<ASTSelectWithUnionQuery>())
        return "uses a subquery";

    if (const auto * function = ast.as<ASTFunction>())
    {
        if (functionIsInOrGlobalInOperator(function->name) && function->arguments && function->arguments->children.size() == 2)
        {
            /// `ASTTableIdentifier` derives from `ASTIdentifier`.
            if (const auto * table = dynamic_cast<const ASTIdentifier *>(function->arguments->children[1].get()))
                return fmt::format("reads the table {}", table->shortName());
        }

        /// `lambda` and `untuple` are not registered in `FunctionFactory`, their arguments are visited below.
        /// Aggregate functions are verified by their finalized values, see `ProjectionDigest`.
        if (function->name != "lambda" && function->name != "untuple"
            && !AggregateFunctionFactory::instance().isAggregateFunctionName(function->name))
        {
            auto builder = FunctionFactory::instance().tryGet(function->name, context);
            if (!builder || !builder->isDeterministic())
                return fmt::format("uses the nondeterministic function {}", function->name);
        }
    }

    for (const auto & child : ast.children)
        if (auto reason = findNonRepeatableExpression(*child, context))
            return reason;
    return {};
}

/// The columns of the projection which are compared: the ones that the projection part stores, calculated from the columns
/// that the parent part stores. A column which a part does not store is filled by its default expression on every read,
/// which can give different values (for example, `rand`). An empty optional means that the projection cannot be verified:
/// such a column can change the groups of an aggregate projection or the rows that pass the `WHERE` of a projection.
std::optional<Names> getColumnsToCompare(
    const ProjectionDescription & projection, const IMergeTreeDataPart & part, const IMergeTreeDataPart & projection_part)
{
    const bool columns_are_copied = projection.type == ProjectionDescription::Type::Normal && !projection.where_clause_ast;

    NameSet not_stored_in_part;
    for (const auto & column : projection.required_columns)
        if (!part.tryGetColumn(column))
            not_stored_in_part.insert(column);

    if (!columns_are_copied && !not_stored_in_part.empty())
        return {};

    Names columns;
    for (const auto & column : projection.sample_block)
    {
        if (projection_part.tryGetColumn(column.name) && !not_stored_in_part.contains(column.name))
            columns.push_back(column.name);
        else if (!columns_are_copied)
            return {};
    }

    if (columns.empty())
        return {};
    return columns;
}

void appendLine(String & text, const String & line)
{
    if (line.empty())
        return;
    if (!text.empty())
        text += '\n';
    text += line;
}

}

ProjectionContentsCheckResult checkProjectionContents(const MergeTreeData::DataPartPtr & part, const ContextPtr & context)
{
    ProjectionContentsCheckResult result;

    /// A projection part can hold lightweight-deleted rows only if its parent part has them.
    if (!part->hasLightweightDelete())
        return result;

    const auto & storage = part->storage;
    const auto metadata_snapshot = storage.getInMemoryMetadataPtr(context, false);

    /// The projection parts of a part with a lightweight delete mask are calculated by mutations and merges, which use the context
    /// of background operations. The settings of the session which runs the check can change the result of a projection query,
    /// so the projections are calculated with the context of a mutation: the functions get it, and the threads of the calculation
    /// have it as their query context, from which some settings are read, for example `session_timezone` by `DateLUT`. The memory,
    /// the counters and the cancellation of the calculation stay with the query which runs the check.
    auto calculation_context = Context::createCopy(storage.getContext()->getBackgroundContext());
    calculation_context->makeQueryContextForMutate(*storage.getSettings());
    calculation_context->setCurrentQueryId(context->getCurrentQueryId());
    calculation_context->setProcessListElement(context->getProcessListElement());

    struct ProjectionToCheck
    {
        const ProjectionDescription * description;
        MergeTreeData::DataPartPtr projection_part;
        Names columns_to_compare;
        ProjectionDigest with_existing_rows;
        ProjectionDigest with_all_rows;
    };

    std::vector<ProjectionToCheck> projections;
    NameSet columns_to_read{RowExistsColumn::name};
    for (const auto & projection : metadata_snapshot->getProjections())
    {
        auto it = part->getProjectionParts().find(projection.name);
        if (it == part->getProjectionParts().end())
            continue;

        if (it->second->is_broken)
        {
            /// A projection part which this check marked broken holds the lightweight-deleted rows until a mutation or a merge
            /// rebuilds it, so it keeps failing the check. `checkDataPart` reports the ones it finds by their row count.
            if (it->second->getBrokenExceptionCode() == ErrorCodes::BROKEN_PROJECTION
                && part->getProjectionPartDeletedRowsReason(*it->second).empty())
                appendLine(result.error, it->second->getBrokenReason());
            continue;
        }

        if (auto reason = findNonRepeatableExpression(*projection.query_ast, calculation_context))
        {
            appendLine(result.note, fmt::format(
                "Projection {} of part {} could not be verified: its query {}", projection.name, part->name, *reason));
            continue;
        }

        /// The check keeps every group of an aggregate projection in memory. The rows of an aggregate projection part are its
        /// groups, because the part is merged by its key.
        const UInt64 max_aggregate_groups = context->getSettingsRef()[Setting::check_query_verify_projection_max_aggregate_groups];
        if (projection.type == ProjectionDescription::Type::Aggregate && max_aggregate_groups != 0
            && it->second->rows_count > max_aggregate_groups)
        {
            appendLine(result.note, fmt::format(
                "Projection {} of part {} could not be verified: its projection part has {} groups, more than "
                "`check_query_verify_projection_max_aggregate_groups` ({})",
                projection.name, part->name, it->second->rows_count, max_aggregate_groups));
            continue;
        }

        auto columns_to_compare = getColumnsToCompare(projection, *part, *it->second);
        if (!columns_to_compare)
        {
            appendLine(result.note, fmt::format(
                "Projection {} of part {} could not be verified: it is calculated from columns which the part or the projection "
                "part does not store, and their default values can differ between reads",
                projection.name, part->name));
            continue;
        }

        projections.push_back({
            &projection,
            it->second,
            *columns_to_compare,
            ProjectionDigest(projection, *columns_to_compare),
            ProjectionDigest(projection, *columns_to_compare)});
        columns_to_read.insert(projection.required_columns.begin(), projection.required_columns.end());
    }

    if (projections.empty())
        return result;

    /// Calculate every projection from the rows of the parent part, with and without its lightweight delete mask.
    {
        ThreadGroupPtr calculation_thread_group;
        if (auto query_thread_group = CurrentThread::getGroup())
            calculation_thread_group = ThreadGroup::createWithQueryContext(calculation_context, std::move(query_thread_group));
        ThreadGroupSwitcher switcher(std::move(calculation_thread_group), ThreadName::UNKNOWN, /*allow_existing_group=*/ true);

        auto pipeline = readPart(storage, metadata_snapshot, part, Names(columns_to_read.begin(), columns_to_read.end()), context);
        PullingPipelineExecutor executor(pipeline);
        Block block;
        UInt64 starting_offset = 0;
        while (executor.pull(block))
        {
            throwIfQueryKilled(context);
            if (block.rows() == 0)
                continue;

            Block block_with_all_rows = block;
            block_with_all_rows.erase(RowExistsColumn::name);

            for (auto & projection : projections)
            {
                projection.with_existing_rows.add(projection.description->calculateByQuery(block, starting_offset, calculation_context));
                projection.with_all_rows.add(projection.description->calculateByQuery(block_with_all_rows, starting_offset, calculation_context));
            }
            starting_offset += block.rows();
        }
    }

    for (auto & projection : projections)
    {
        const auto & description = *projection.description;

        ProjectionDigest stored(description, projection.columns_to_compare);
        {
            auto pipeline = readPart(storage, description.metadata, projection.projection_part, projection.columns_to_compare, context);
            PullingPipelineExecutor executor(pipeline);
            while (true)
            {
                Block block;
                if (!executor.pull(block))
                    break;
                throwIfQueryKilled(context);
                stored.add(std::move(block));
            }
        }

        const RowsDigest stored_digest = stored.finish();
        const RowsDigest with_existing_rows = projection.with_existing_rows.finish();
        const RowsDigest with_all_rows = projection.with_all_rows.finish();

        if (stored_digest == with_existing_rows)
        {
            if (equalUpToRounding(stored.getFinalized(), projection.with_existing_rows.getFinalized(), stored.getInexactColumns()))
                continue;

            /// Lightweight-deleted rows can explain the difference, but only in floating-point results, which can also differ by
            /// rounding: marking a projection broken requires a certain cause, see below.
            appendLine(result.note, fmt::format(
                "Projection {} of part {} could not be verified: its floating-point aggregate results differ from the calculation "
                "from the existing rows of the part by more than rounding explains, while its keys and its other results match it",
                description.name, part->name));
            continue;
        }

        /// The digests do not include floating-point aggregate results, so a projection part is found to hold lightweight-deleted
        /// rows only by exact values, which rounding cannot change: keys, counts, and so on.

        if (stored_digest == with_all_rows)
        {
            String reason = fmt::format(
                "Projection {} of part {} holds lightweight-deleted rows: it matches the projection calculated from all {} rows "
                "of the part instead of its existing rows",
                description.name, part->name, part->rows_count);
            projection.projection_part->setBrokenReason(reason, ErrorCodes::BROKEN_PROJECTION);
            appendLine(result.error, reason);
        }
        /// A projection part which holds lightweight-deleted rows matches the calculation from all rows and is marked broken above,
        /// whether or not `IMergeTreeDataPart::getProjectionPartDeletedRowsReason` found it when the part was loaded: the ones it
        /// found are broken already, so they are skipped above and reported by `checkDataPart`. A normal projection part which
        /// matches neither calculation differs for an unknown reason, so it fails the check, but it is not marked broken: only
        /// lightweight-deleted rows are a certain cause.
        else if (description.type == ProjectionDescription::Type::Normal)
        {
            appendLine(result.error, fmt::format(
                "Projection {} of part {} does not match the projection calculated from the part: it has {} rows, "
                "the calculation has {} rows",
                description.name, part->name, stored_digest.rows, with_existing_rows.rows));
        }
        else
        {
            appendLine(result.note, fmt::format(
                "Projection {} of part {} could not be verified: its aggregate states match neither the calculation from the "
                "existing rows of the part nor the one from all its rows",
                description.name, part->name));
        }
    }

    return result;
}

CheckResult addProjectionContentsCheck(const MergeTreeData::DataPartPtr & part, const ContextPtr & context, CheckResult result)
{
    ProjectionContentsCheckResult projections;
    try
    {
        projections = checkProjectionContents(part, context);
    }
    catch (...)
    {
        if (isRetryableException(std::current_exception()) || isQueryCancellation(std::current_exception()))
            throw;
        projections.error = getCurrentExceptionMessage(false);
    }

    if (!projections.error.empty())
    {
        if (result.success)
            result.failure_message.clear();
        result.success = false;
        appendLine(result.failure_message, projections.error);
    }

    /// The projections which could not be verified are reported whether the part passed or failed the check.
    appendLine(result.failure_message, projections.note);
    return result;
}

}
