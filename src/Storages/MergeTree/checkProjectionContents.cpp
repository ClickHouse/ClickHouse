#include <Storages/MergeTree/checkProjectionContents.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnsNumber.h>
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
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/misc.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Interpreters/sortBlock.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Planner/PlannerProjection.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/MergeTreeDataWriter.h>
#include <Storages/MergeTree/MergeTreeSequentialSource.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Storages/ProjectionsDescription.h>
#include <Storages/StorageSnapshot.h>

#include <array>
#include <unordered_set>


namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 check_query_verify_projection_max_aggregate_groups;
}

namespace ErrorCodes
{
    extern const int BROKEN_PROJECTION;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// An order-independent digest of a multiset of rows.
struct RowsDigest
{
    size_t rows = 0;
    UInt128 sum = 0;
    /// The digest of whole rows, with the results which depend on the order of the rows, see `ProjectionDigest`.
    UInt128 full_sum = 0;

    /// Whether the values which do not depend on the order of the rows are equal: the rows, the keys and the exact results.
    bool operator==(const RowsDigest & other) const { return rows == other.rows && sum == other.sum; }
};

/// Whether a value of the type can differ when the same rows are aggregated in another order: a floating-point number, which
/// is rounded differently, or the state of an aggregate function, whose representation can depend on the order of the rows.
bool dependsOnOrderOfRows(const DataTypePtr & type)
{
    const auto nested = removeLowCardinalityAndNullable(type);
    if (isFloat(nested) || typeid_cast<const DataTypeAggregateFunction *>(nested.get()))
        return true;
    if (const auto * array = typeid_cast<const DataTypeArray *>(nested.get()))
        return dependsOnOrderOfRows(array->getNestedType());
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(nested.get()))
        return std::ranges::any_of(tuple->getElements(), [](const DataTypePtr & element) { return dependsOnOrderOfRows(element); });
    if (const auto * map = typeid_cast<const DataTypeMap *>(nested.get()))
        return dependsOnOrderOfRows(map->getNestedType());
    /// The types of the values of these types are not known in advance.
    const WhichDataType which(nested);
    return which.isVariant() || which.isDynamic() || which.isObject();
}

/// Whether the finalized result of the aggregate function with these states is the same for the same rows in any order. Only
/// the functions known to be exact count, with the combinators which keep it: others can depend on the order (`any`,
/// `groupArray`), sample their input (`quantile`), approximate (`uniq`), or round (`avg`, `sum` of floating-point numbers),
/// and not all of them are marked as order-dependent.
bool isExactResult(const DataTypeAggregateFunction & state_type)
{
    static const std::unordered_set<std::string_view> exact_functions{
        "count", "sum", "sumWithOverflow", "min", "max", "uniqExact", "groupBitAnd", "groupBitOr", "groupBitXor"};
    static const std::array<std::string_view, 4> exact_combinators{"If", "OrNull", "OrDefault", "Distinct"};

    const auto & factory = AggregateFunctionFactory::instance();
    String name = state_type.getFunctionName();
    while (true)
    {
        if (exact_functions.contains(factory.getAliasToOrName(factory.getCanonicalNameIfAny(name))))
            return !dependsOnOrderOfRows(state_type.getReturnType());

        const auto combinator = std::ranges::find_if(
            exact_combinators, [&](std::string_view suffix) { return name.size() > suffix.size() && name.ends_with(suffix); });
        if (combinator == exact_combinators.end())
            return false;
        name.resize(name.size() - combinator->size());
    }
}

/// The digest of the rows of one projection, calculated from blocks of the projection part or of its calculation.
/// The blocks of an aggregate projection can hold several rows for one key, so they are merged by the key, as the
/// writer of a projection part merges them. Only some results are the same for the same rows aggregated in another order,
/// which differs between the projection part and the calculation, see `isExactResult`: their states are finalized, and the
/// values are hashed. The states of the other results are hashed as they are, without finalizing them, which can fail for a
/// group (for example, `mannWhitneyUTest` of a group with one sample). `RowsDigest::sum` leaves them out, and
/// `RowsDigest::full_sum` hashes whole rows, so that a result stays with its key.
class ProjectionDigest
{
public:
    /// `max_groups_` limits the groups of an aggregate projection kept in memory, 0 means no limit, see `isOverGroupLimit`.
    ProjectionDigest(const ProjectionDescription & projection_, Names column_names_, UInt64 max_groups_ = 0)
        : projection(projection_), column_names(std::move(column_names_)), max_groups(max_groups_)
    {
    }

    /// Whether an aggregate projection has more groups than the limit. Then its states are released and nothing more is added,
    /// so the digest is not calculated.
    [[nodiscard]] bool isOverGroupLimit() const { return over_group_limit; }

    void add(Block block)
    {
        if (block.rows() == 0 || over_group_limit)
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
                    if (const auto * state_type = typeid_cast<const DataTypeAggregateFunction *>(column.type.get()))
                    {
                        if (!isExactResult(*state_type))
                            continue;
                        column.column = ColumnAggregateFunction::convertToValues(IColumn::mutate(std::move(column.column)));
                        column.type = state_type->getReturnType();
                    }
                    exact_columns.push_back(name);
                }
                addRows(merged, exact_columns);
                digest.full_sum = hashRows(merged, column_names);
                merged = {};
            }
        }
        return digest;
    }

private:
    static UInt128 hashRows(const Block & block, const Names & names)
    {
        if (names.empty())
            return 0;

        std::vector<ColumnPtr> columns;
        columns.reserve(names.size());
        for (const auto & name : names)
            columns.push_back(block.getByName(name).column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality());

        UInt128 sum = 0;
        for (size_t row = 0; row < block.rows(); ++row)
        {
            SipHash hash;
            for (const auto & column : columns)
                column->updateHashWithValue(row, hash);
            sum += hash.get128();
        }
        return sum;
    }

    void addRows(const Block & block, const Names & names)
    {
        digest.sum += hashRows(block, names);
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

        if (max_groups != 0 && merged.rows() > max_groups)
        {
            over_group_limit = true;
            merged = {};
        }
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
    const UInt64 max_groups;
    bool over_group_limit = false;
    RowsDigest digest;

    Blocks pending;
    size_t pending_rows = 0;
    Block merged;
};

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

/// Returns the first function in the calculation of a projection which can return different results for the same arguments, as
/// the calculation resolves it. The query alone does not tell it, because a function can take the property from its arguments:
/// for example, `arrayReduce` from the aggregate function it calls, which can sample its input (`groupArraySample`).
std::optional<String> findNondeterministicFunctionInCalculation(
    const ProjectionDescription & projection,
    const Block & parent_header,
    const StorageInMemoryMetadata & table_metadata,
    const ContextPtr & context)
{
    /// A normal projection without `WHERE` copies the columns of its parent part, see `ProjectionDescription::calculateByQuery`.
    if (projection.type == ProjectionDescription::Type::Normal && !projection.where_clause_ast)
        return {};

    /// The same plan as `ProjectionDescription::calculateByQuery` builds, for the same structure of the source.
    Block source;
    for (const auto & name : projection.required_columns)
        source.insert(parent_header.getByName(name).cloneEmpty());
    if (projection.with_parent_part_offset)
        source.insert({ColumnUInt64::create(), make_intrusive<DataTypeUInt64>(), "_part_offset"});

    ProjectionPlanner planner(projection.query_ast, projection.createQuerySource(table_metadata), createContextForStoredDefinition(context));
    auto plan = projection.type == ProjectionDescription::Type::Aggregate
        ? planner.buildPlanForAggregateProjection(std::move(source))
        : planner.buildPlanForNormalProjection(std::move(source));

    std::vector<const QueryPlan::Node *> nodes{plan.getRootNode()};
    while (!nodes.empty())
    {
        const auto * node = nodes.back();
        nodes.pop_back();

        const ActionsDAG * dag = nullptr;
        if (const auto * expression = typeid_cast<const ExpressionStep *>(node->step.get()))
            dag = &expression->getExpression();
        else if (const auto * filter = typeid_cast<const FilterStep *>(node->step.get()))
            dag = &filter->getExpression();

        if (dag)
        {
            for (const auto & dag_node : dag->getNodes())
            {
                if (dag_node.type == ActionsDAG::ActionType::ARRAY_JOIN)
                    return "arrayJoin";
                if (dag_node.type == ActionsDAG::ActionType::FUNCTION && dag_node.function_base && !dag_node.function_base->isDeterministic())
                    return dag_node.function_base->getName();
            }
        }

        for (const auto * child : node->children)
            nodes.push_back(child);
    }
    return {};
}

/// Adds the required columns of a projection which the parent part does not store, and which therefore are not read, as columns
/// of the default values of their types. Only a normal projection without `WHERE` can be checked with such a column, and it
/// only copies it and leaves it out of the comparison, see `getColumnsToCompare`, so its values do not matter.
/// A required column can also be a virtual column of the table (`_table`, `_database`, `_sample_factor`).
void addColumnsNotStoredInPart(Block & block, const ProjectionDescription & projection, const StorageSnapshot & storage_snapshot)
{
    const auto options = GetColumnsOptions(GetColumnsOptions::AllPhysical)
        .withSubcolumns()
        .withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All);
    for (const auto & name : projection.required_columns)
    {
        if (block.has(name))
            continue;
        const auto type = storage_snapshot.getColumn(options, name).type;
        block.insert({type->createColumnConstWithDefaultValue(block.rows())->convertToFullColumnIfConst(), type, name});
    }
}

/// The columns of the projection which are compared: the ones that the projection part stores, calculated from the columns
/// that the parent part stores. A column which a part does not store is filled by its default expression on every read,
/// which can give different values (for example, `rand`). An empty optional means that the projection cannot be verified:
/// such a column can change the groups of an aggregate projection or the rows that pass the `WHERE` of a projection.
std::optional<Names> getColumnsToCompare(
    const ProjectionDescription & projection,
    const IMergeTreeDataPart & part,
    const IMergeTreeDataPart & projection_part,
    const StorageInMemoryMetadata & table_metadata)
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
        /// A subcolumn (`x.a`) is filled together with its column (`x`), so it is calculated from the parent part only if the
        /// part stores that column.
        String column_in_storage = column.name;
        if (auto table_column = table_metadata.getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::All, column.name))
            column_in_storage = table_column->getNameInStorage();

        if (projection_part.tryGetColumn(column.name) && !not_stored_in_part.contains(column.name)
            && !not_stored_in_part.contains(column_in_storage))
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

struct ProjectionContentsCheckResult
{
    /// The projections whose parts do not match their parent part. Not empty means that the check failed.
    String error;
    /// The projections whose parts could not be verified, see below.
    String note;
};

/** Verifies the projection parts of a part with a lightweight delete mask against the part's rows.
  *
  * Every projection part which is not broken is calculated again from the parent part twice, once from the rows which exist and
  * once from all rows, and the three results are compared as sets of rows, see `ProjectionDigest`. Only the values which do not
  * depend on the order of the rows decide (the keys and the exact aggregate results, see `isExactResult`):
  * - equal to the calculation from the existing rows: the projection part is correct, unless its other results differ, which
  *   is reported as not verified;
  * - equal to the calculation from all rows only: it holds lightweight-deleted rows, as older versions wrote it, so it is
  *   marked broken: queries read the parent part instead, and the next mutation or merge rebuilds it;
  * - equal to neither: a normal projection part fails the check, an aggregate one is reported as not verified.
  *
  * A projection whose calculation cannot be repeated with the same result (a nondeterministic function, a subquery, a table
  * on the right side of `IN`, a column with a default which the parts do not store), or an aggregate projection with more
  * groups than `check_query_verify_projection_max_aggregate_groups`, is not calculated, and is reported as not verified. A
  * projection part which this check marked broken before is reported again, until a mutation or a merge rebuilds it.
  */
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
        /// The calculation of the projection is not repeatable, so it is not verified.
        bool not_repeatable = false;
        /// The calculation from all rows failed, see below.
        bool all_rows_failed = false;
    };

    /// The check keeps every group of an aggregate projection in memory, for the projection part and for both calculations.
    const UInt64 max_aggregate_groups = context->getSettingsRef()[Setting::check_query_verify_projection_max_aggregate_groups];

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

        /// The description replaces the scalar subqueries of the query with their values when it is built, see
        /// `storeValuesOfScalarSubqueries`, so the definition, which keeps the query as it is written, is checked too.
        auto reason = findNonRepeatableExpression(*projection.query_ast, calculation_context);
        if (!reason && projection.definition_ast)
            reason = findNonRepeatableExpression(*projection.definition_ast, calculation_context);
        if (reason)
        {
            appendLine(result.note, fmt::format(
                "Projection {} of part {} could not be verified: its query {}", projection.name, part->name, *reason));
            continue;
        }

        /// The check keeps every group of an aggregate projection in memory. The rows of an aggregate projection part are its
        /// groups, because the part is merged by its key.
        if (projection.type == ProjectionDescription::Type::Aggregate && max_aggregate_groups != 0
            && it->second->rows_count > max_aggregate_groups)
        {
            appendLine(result.note, fmt::format(
                "Projection {} of part {} could not be verified: its projection part has {} groups, more than "
                "`check_query_verify_projection_max_aggregate_groups` ({})",
                projection.name, part->name, it->second->rows_count, max_aggregate_groups));
            continue;
        }

        auto columns_to_compare = getColumnsToCompare(projection, *part, *it->second, *metadata_snapshot);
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
            ProjectionDigest(projection, *columns_to_compare, max_aggregate_groups),
            ProjectionDigest(projection, *columns_to_compare, max_aggregate_groups)});
        /// The columns which the parent part does not store are not read: the reader would evaluate their defaults on the deleted
        /// rows too, where they can fail (for example, a division by zero). See `addColumnsNotStoredInPart`.
        for (const auto & column : projection.required_columns)
            if (part->tryGetColumn(column))
                columns_to_read.insert(column);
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
        const StorageSnapshot storage_snapshot(storage, metadata_snapshot);

        for (auto & projection : projections)
        {
            if (auto function = findNondeterministicFunctionInCalculation(
                    *projection.description, pipeline.getHeader(), *metadata_snapshot, calculation_context))
            {
                appendLine(result.note, fmt::format(
                    "Projection {} of part {} could not be verified: its query uses the nondeterministic function {}",
                    projection.description->name, part->name, *function));
                projection.not_repeatable = true;
            }
        }
        if (std::ranges::all_of(projections, [](const ProjectionToCheck & projection) { return projection.not_repeatable; }))
            return result;

        PullingPipelineExecutor executor(pipeline);
        Block block;
        UInt64 starting_offset = 0;
        while (executor.pull(block))
        {
            throwIfQueryKilled(context);
            if (block.rows() == 0)
                continue;

            for (const auto & projection : projections)
                if (!projection.not_repeatable)
                    addColumnsNotStoredInPart(block, *projection.description, storage_snapshot);

            Block block_with_all_rows = block;
            block_with_all_rows.erase(RowExistsColumn::name);

            for (auto & projection : projections)
            {
                if (projection.not_repeatable)
                    continue;
                projection.with_existing_rows.add(projection.description->calculateByQuery(block, starting_offset, *metadata_snapshot, calculation_context));

                /// The calculation from all rows evaluates the projection on the deleted rows too, which can fail where the existing
                /// rows do not (for example, a division by zero). Then the projection part cannot hold the deleted rows either: an older
                /// version which calculated it from all rows would have failed the same way. So the projection part is compared only
                /// with the calculation from the existing rows. A bug or an error which says nothing about the rows still propagates.
                if (projection.all_rows_failed)
                    continue;
                try
                {
                    projection.with_all_rows.add(projection.description->calculateByQuery(block_with_all_rows, starting_offset, *metadata_snapshot, calculation_context));
                }
                catch (const Exception & e)
                {
                    if (e.code() == ErrorCodes::LOGICAL_ERROR || isRetryableException(std::current_exception())
                        || isQueryCancellation(std::current_exception()))
                        throw;
                    projection.all_rows_failed = true;
                }
            }
            starting_offset += block.rows();
        }
    }

    for (auto & projection : projections)
    {
        if (projection.not_repeatable)
            continue;

        const auto & description = *projection.description;

        /// Finishing a digest can merge its groups for the first time, and so find that they are over the limit.
        const RowsDigest with_existing_rows = projection.with_existing_rows.finish();

        /// The projection part has at most `max_aggregate_groups` groups, see above. More groups in the calculation from the
        /// existing rows mean that it does not match it, but not why, because the calculation from all rows has even more.
        if (projection.with_existing_rows.isOverGroupLimit())
        {
            appendLine(result.note, fmt::format(
                "Projection {} of part {} could not be verified: its calculation from the existing rows of the part has more than "
                "`check_query_verify_projection_max_aggregate_groups` ({}) groups",
                description.name, part->name, max_aggregate_groups));
            continue;
        }

        /// A projection part which holds the lightweight-deleted rows has as many groups as the calculation from all rows, so if
        /// that calculation has more groups than the projection part may have, the projection part does not hold them.
        /// Finished only when it is needed: finishing merges the groups, which can fail or take memory.
        const RowsDigest with_all_rows = projection.with_all_rows.finish();
        const bool all_rows_unavailable = projection.all_rows_failed || projection.with_all_rows.isOverGroupLimit();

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

        if (stored_digest == with_existing_rows)
        {
            if (stored_digest.full_sum == with_existing_rows.full_sum)
                continue;

            /// Lightweight-deleted rows can explain the difference, but so can another order of the rows, so it is not decided.
            /// Marking a projection broken requires a certain cause, see below.
            appendLine(result.note, fmt::format(
                "Projection {} of part {} could not be verified: its aggregate results which can differ for the same rows "
                "(floating-point numbers, sampling, approximate or order-dependent aggregate functions, aggregate states) differ "
                "from the calculation from the existing rows of the part, while its keys and its exact results match it",
                description.name, part->name));
            continue;
        }

        /// The digests do not include the results which depend on the order of the rows, so a projection part is found to hold
        /// lightweight-deleted rows only by values which another order cannot change: keys, counts, and so on.

        if (!all_rows_unavailable && stored_digest == with_all_rows)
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
