#include <Processors/QueryPlan/QueryPlanShapeHash.h>

#include "config.h"

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/Collator.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Common/CurrentThread.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/StackWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block.h>
#include <Core/SortDescription.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/WindowDescription.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/BlockNestedLoopJoinStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FillingStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/InequalityJoinStep.h>
#include <Processors/QueryPlan/IntersectOrExceptStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/Profiling/Capture/PlanWalk.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/ReadFromRemote.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/QueryPlan/TotalsHavingStep.h>
#include <Processors/QueryPlan/WindowStep.h>
#include <Storages/IStorage.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/SelectQueryInfo.h>
#include <Dictionaries/IDictionary.h>
#include <Interpreters/DirectJoinMergeTreeEntity.h>
#include <Storages/StorageJoin.h>
#include <Storages/StorageView.h>
#include <Storages/StorageLog.h>
#include <Storages/StorageSnapshot.h>

#include <fmt/format.h>

#if USE_EMBEDDED_COMPILER
#include <Interpreters/JIT/CompileDAG.h>
#endif

namespace DB
{

namespace
{

/// Stands in for a column a step names but its input header does not have.
constexpr size_t COLUMN_NOT_IN_HEADER = std::numeric_limits<size_t>::max();

/// Every string goes in with its length, so that consecutive strings cannot run together: without it
/// the table `ab`.`c` and the table `a`.`bc` would hash alike.
void hashString(std::string_view value, SipHash & hash)
{
    hash.update(value.size());
    hash.update(value.data(), value.size());
}

bool isTemporaryTableName(std::string_view table_name)
{
    return table_name.starts_with("_tmp_");
}

/// A table by its database and name, a temporary table by the name it was given: the query being
/// planned, on this thread, knows the temporary tables of its session by their names.
void hashStorageID(const StorageID & storage_id, SipHash & hash)
{
    hashString(storage_id.database_name, hash);

    if (storage_id.database_name != DatabaseCatalog::TEMPORARY_DATABASE || !isTemporaryTableName(storage_id.table_name))
    {
        hashString(storage_id.table_name, hash);
        return;
    }

    /// A temporary table is named `_tmp_<UUID>` afresh each time it is created. One the session
    /// created is known by the name it was given; one the query creates for itself, such as the
    /// one a materialized CTE is written to, is hashed with the plan that fills it.
    /// The global context has no session, and no temporary tables of one.
    const auto context = CurrentThread::tryGetQueryContext();
    if (context && !context->isGlobalContext())
    {
        /// A table of the session is known by the name the user gave it.
        if (context->hasSessionContext())
        {
            for (const auto & [name, table] : context->getSessionContext()->getExternalTables())
            {
                if (table && table->getStorageID() == storage_id)
                {
                    hashString(name, hash);
                    return;
                }
            }
        }

        for (const auto & [name, table] : context->getExternalTables())
        {
            if (table && table->getStorageID() == storage_id)
            {
                /// A materialized CTE is registered with the query as `_materialized_cte_<name>_<random
                /// number>` (see `MaterializedCTE`), so only the name of the CTE is kept.
                std::string_view table_name = name;
                if (table_name.starts_with("_materialized_cte_"))
                    table_name = table_name.substr(0, table_name.rfind('_'));
                hashString(table_name, hash);
                return;
            }
        }
    }
    hashString("_tmp_", hash);
}

/// The result type of a function, without the width of its numbers. A literal is typed by its value
/// -- `5` is a `UInt8` and `500` a `UInt16` -- and the width carries over into the result of every
/// function above it, so `a + 5` is a `UInt16` and `a + 500` a `UInt32`. Only whether a number is
/// signed, unsigned or floating point is kept, which is enough to keep `CAST(x, 'Int32')` and
/// `CAST(x, 'String')` apart once their constant argument is erased, though not `CAST(x, 'Int32')`
/// and `CAST(x, 'Int64')`.
void hashResultType(const IDataType & type, SipHash & hash)
{
    const WhichDataType which(type);
    if (which.isUInt())
    {
        hashString("UInt", hash);
    }
    else if (which.isInt())
    {
        hashString("Int", hash);
    }
    else if (which.isFloat())
    {
        hashString("Float", hash);
    }
    else if (const auto * nullable = typeid_cast<const DataTypeNullable *>(&type))
    {
        hashString("Nullable", hash);
        hashResultType(*nullable->getNestedType(), hash);
    }
    else if (const auto * low_cardinality = typeid_cast<const DataTypeLowCardinality *>(&type))
    {
        hashString("LowCardinality", hash);
        hashResultType(*low_cardinality->getDictionaryType(), hash);
    }
    else if (const auto * array = typeid_cast<const DataTypeArray *>(&type))
    {
        hashString("Array", hash);
        hashResultType(*array->getNestedType(), hash);
    }
    else if (const auto * tuple = typeid_cast<const DataTypeTuple *>(&type))
    {
        hashString("Tuple", hash);
        hash.update(tuple->getElements().size());
        for (const auto & element : tuple->getElements())
            hashResultType(*element, hash);
    }
    else if (const auto * variant = typeid_cast<const DataTypeVariant *>(&type))
    {
        /// The alternatives are ordered by their names, which carry the widths; hashed in an order
        /// that does not depend on them.
        hashString("Variant", hash);
        VectorWithMemoryTracking<UInt128> alternatives;
        for (const auto & alternative : variant->getVariants())
        {
            SipHash alternative_hash;
            hashResultType(*alternative, alternative_hash);
            alternatives.push_back(alternative_hash.get128());
        }
        std::ranges::sort(alternatives);
        /// `UInt8` and `UInt64` are both an unsigned number once their widths are dropped.
        alternatives.erase(std::unique(alternatives.begin(), alternatives.end()), alternatives.end());
        hash.update(alternatives.size());
        for (const auto & alternative : alternatives)
            hash.update(alternative);
    }
    else if (const auto * map = typeid_cast<const DataTypeMap *>(&type))
    {
        hashString("Map", hash);
        hashResultType(*map->getKeyType(), hash);
        hashResultType(*map->getValueType(), hash);
    }
    else if (const auto * function = typeid_cast<const DataTypeFunction *>(&type))
    {
        hashString("Function", hash);
        hash.update(function->getArgumentTypes().size());
        for (const auto & argument : function->getArgumentTypes())
            hashResultType(*argument, hash);
        if (function->getReturnType())
            hashResultType(*function->getReturnType(), hash);
    }
    else if (const auto * aggregate_function = typeid_cast<const DataTypeAggregateFunction *>(&type))
    {
        /// The state of an aggregate function, as a remote shard sends it: the function without its
        /// parameters, which are literals, and the types of its arguments.
        hashString("AggregateFunction", hash);
        hashString(aggregate_function->getFunction()->getName(), hash);
        const auto arguments = aggregate_function->getArgumentsDataTypes();
        hash.update(arguments.size());
        for (const auto & argument : arguments)
            hashResultType(*argument, hash);
    }
    else
    {
        hashString(type.getName(), hash);
    }
}

bool isTextIndexColumnName(std::string_view name)
{
    if (!name.starts_with("__text_index_"))
        return false;
    const size_t separator = name.rfind('_');
    const std::string_view suffix = name.substr(separator + 1);
    return suffix.size() == 32 && std::ranges::all_of(suffix, [](char c) { return isNumericASCII(c) || (c >= 'a' && c <= 'f'); });
}

/// A column a step refers to by name. Within a plan the name is the result name of the expression
/// that produced the column, which carries the literals of that expression, so the column is
/// identified by its position in the header instead.
///
/// Without a header the names are hashed as they are, which is only right where they are names of
/// storage columns -- the filters a source step applies while reading.
void hashColumn(const String & name, const Block * header, SipHash & hash)
{
    if (!header)
    {
        /// A text index read directly adds a virtual column for each search, named
        /// `__text_index_<index>_<function>_<hash of the searched terms>` (see
        /// `MergeTreeIndexConditionText`): the terms are literals, so only the index and the function
        /// are kept.
        /// The prefix is not reserved, so a column of the table may have it too: only a name that ends
        /// in such a hash, 32 hexadecimal digits, is cut.
        hashString(isTextIndexColumnName(name) ? std::string_view(name).substr(0, name.rfind('_')) : std::string_view(name), hash);
        return;
    }

    hash.update(header->findPositionByName(name).value_or(COLUMN_NOT_IN_HEADER));
}

void hashColumns(const Names & names, const Block * header, SipHash & hash)
{
    hash.update(names.size());
    for (const auto & name : names)
        hashColumn(name, header, hash);
}

void hashSortDescription(const SortDescription & description, const Block * header, SipHash & hash)
{
    hash.update(description.size());
    for (const auto & column : description)
    {
        hashColumn(column.column_name, header, hash);
        hash.update(column.direction);
        hash.update(column.nulls_direction);
        hash.update(column.with_fill);
        if (column.collator)
            hashString(column.collator->getLocale(), hash);
    }
}

/// The shape of an expression: which operations, in what arrangement, over which input columns.
///
/// Each node hashes as its operation and the hashes of its children, so the hash does not depend on
/// how the nodes are shared or on what they are named. Unlike `ActionsDAG::updateHash`, which has to
/// tell two constants apart, this hashes no constant and no name:
///  - a node holding a constant hashes as "a constant", without its value and without its type,
///    since `5` and `500` are a `UInt8` and a `UInt16`; that includes a function the planner folded
///    into a constant;
///  - no `result_name` is hashed, because a constant's name is its value and is part of the name of
///    every node above it, and an `ALIAS` hashes as the node it names;
///  - an `INPUT` is identified by its position in `input_header`.
/// The result types of functions are kept, without the width of their numbers, see `hashResultType`.
/// The body of a lambda is hashed as well.
///
/// A part of the expression the JIT compiled into one function hashes as the nodes it was compiled
/// from would, see `hashCompiledFunction`: an expression is compiled once it has been seen often
/// enough, and the same query must not get another hash for that.
void hashActionsDAG(const ActionsDAG & dag, const Block * input_header, SipHash & hash);

using NodeHashes = UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, UInt128>;

UInt128 constantHash()
{
    SipHash hash;
    hashString("constant", hash);
    return hash.get128();
}

/// The body of a lambda, which is not among the children of the node that holds it, as it was
/// before the JIT compiled any of it. Its inputs are the lambda's arguments and the columns it
/// captures, identified by their position among the body's inputs, since the captured columns are
/// named after their expressions.
void hashLambda(const LambdaCapture & capture, const ActionsDAG & body, SipHash & hash)
{
    hashString("lambda", hash);
    hash.update(capture.lambda_arguments.size());
    for (const auto & argument : capture.lambda_arguments)
        hashResultType(*argument.type, hash);
    hashResultType(*capture.return_type, hash);

    Block body_header;
    for (const auto * input : body.getInputs())
        body_header.insert({nullptr, input->result_type, input->result_name});
    hashActionsDAG(body, &body_header, hash);
}

/// The lambda a node holds, if it is one: as a function with captured columns, whose children are
/// those columns, or folded into a constant when it captures none.
bool tryHashLambda(const ActionsDAG::Node & node, SipHash & hash)
{
    if (node.type == ActionsDAG::ActionType::FUNCTION)
    {
        if (const auto * function_capture = typeid_cast<const FunctionCapture *>(node.function_base.get()))
        {
            hashLambda(function_capture->getCapture(), function_capture->getActionsDAGForSemanticAnalysis(), hash);
            return true;
        }
    }

    if (node.column && node.result_type && WhichDataType(node.result_type).isFunction())
    {
        const IColumn * column = node.column.get();
        if (const auto * column_const = typeid_cast<const ColumnConst *>(column))
            column = &column_const->getDataColumn();
        if (const auto * column_function = typeid_cast<const ColumnFunction *>(column))
        {
            if (const auto * function_expression = typeid_cast<const FunctionExpression *>(column_function->getFunction().get()))
            {
                hashLambda(function_expression->getCapture(), function_expression->getActionsDAGForSemanticAnalysis(), hash);
                return true;
            }
        }
    }

    return false;
}

UInt128 functionHash(const IFunctionBase & function, const DataTypePtr & result_type, const VectorWithMemoryTracking<UInt128> & children)
{
    SipHash hash;
    hash.update(ActionsDAG::ActionType::FUNCTION);
    hashString(function.getName(), hash);
    hashResultType(*result_type, hash);
    hash.update(children.size());
    for (const auto & child : children)
        hash.update(child);
    return hash.get128();
}

#if USE_EMBEDDED_COMPILER
/// A function the JIT compiled from a part of the expression hashes as the nodes it replaced: its
/// `INPUT`s are its children, in order, its `CONSTANT`s are constants, and its `FUNCTION`s are the
/// functions of the nodes it was compiled from (see `getCompilableDAG`).
std::optional<UInt128> hashCompiledFunction(const ActionsDAG::Node & node, const NodeHashes & hashes)
{
    const auto * compile_dag = CompileDAG::tryGetFrom(*node.function_base);
    if (!compile_dag)
        return std::nullopt;

    VectorWithMemoryTracking<UInt128> compiled_hashes;
    compiled_hashes.reserve(compile_dag->getNodesCount());
    size_t next_input = 0;
    for (size_t i = 0; i < compile_dag->getNodesCount(); ++i)
    {
        const auto & compiled = (*compile_dag)[i];
        switch (compiled.type)
        {
            case CompileDAG::CompileType::INPUT:
                compiled_hashes.push_back(hashes.at(node.children.at(next_input++)));
                break;
            case CompileDAG::CompileType::CONSTANT:
                compiled_hashes.push_back(constantHash());
                break;
            case CompileDAG::CompileType::FUNCTION:
            {
                VectorWithMemoryTracking<UInt128> arguments;
                arguments.reserve(compiled.arguments.size());
                for (size_t argument : compiled.arguments)
                    arguments.push_back(compiled_hashes.at(argument));
                compiled_hashes.push_back(functionHash(*compiled.function, compiled.result_type, arguments));
                break;
            }
        }
    }
    return compiled_hashes.back();
}
#endif

UInt128 hashNodeOfDAG(const ActionsDAG::Node & node, const Block * input_header, const NodeHashes & hashes)
{
    using ActionType = ActionsDAG::ActionType;

    if (node.type == ActionType::ALIAS)
        return hashes.at(node.children.front());

    SipHash hash;
    if (tryHashLambda(node, hash))
    {
        hash.update(node.children.size());
        for (const auto * child : node.children)
            hash.update(hashes.at(child));
        return hash.get128();
    }

    if (node.column && isColumnConst(*node.column))
        return constantHash();

    switch (node.type)
    {
        case ActionType::INPUT:
            hash.update(ActionType::INPUT);
            hashColumn(node.result_name, input_header, hash);
            return hash.get128();
        case ActionType::COLUMN:
            return constantHash();
        case ActionType::FUNCTION:
        {
#if USE_EMBEDDED_COMPILER
            if (node.is_function_compiled)
            {
                if (auto compiled = hashCompiledFunction(node, hashes))
                    return *compiled;
            }
#endif
            VectorWithMemoryTracking<UInt128> children;
            children.reserve(node.children.size());
            for (const auto * child : node.children)
                children.push_back(hashes.at(child));
            return functionHash(*node.function_base, node.result_type, children);
        }
        case ActionType::PLACEHOLDER:
            hash.update(ActionType::PLACEHOLDER);
            hashString(node.result_type->getName(), hash);
            return hash.get128();
        case ActionType::ARRAY_JOIN:
            hash.update(ActionType::ARRAY_JOIN);
            hash.update(hashes.at(node.children.front()));
            return hash.get128();
        case ActionType::ALIAS:
            break;
    }
    return hash.get128();
}

void hashActionsDAG(const ActionsDAG & dag, const Block * input_header, SipHash & hash)
{
    using Node = ActionsDAG::Node;

    NodeHashes hashes;

    struct Frame
    {
        const Node * node = nullptr;
        size_t next_child = 0;
    };

    hash.update(dag.getOutputs().size());
    for (const auto * output : dag.getOutputs())
    {
        StackWithMemoryTracking<Frame> stack;
        if (!hashes.contains(output))
            stack.push({.node = output});

        while (!stack.empty())
        {
            auto & frame = stack.top();
            if (frame.next_child == frame.node->children.size())
            {
                hashes.emplace(frame.node, hashNodeOfDAG(*frame.node, input_header, hashes));
                stack.pop();
                continue;
            }

            const auto * child = frame.node->children[frame.next_child++];
            if (!hashes.contains(child))
                stack.push({.node = child});
        }

        hash.update(hashes.at(output));
    }
}

/// An expression a join evaluates over pairs of rows, such as the residual condition of an
/// inequality join: its inputs by position among the columns it requires, and where each of those
/// comes from, which side and which position in that side's header.
template <typename Source>
void hashExpressionOverBothSides(const ExpressionActions & actions, const VectorWithMemoryTracking<Source> & inputs, SipHash & hash)
{
    Block required;
    for (const auto & column : actions.getRequiredColumnsWithTypes())
        required.insert({nullptr, column.type, column.name});
    hashActionsDAG(actions.getActionsDAG(), &required, hash);

    hash.update(inputs.size());
    for (const auto & input : inputs)
    {
        hash.update(input.side);
        hash.update(input.position);
    }
}

/// The position of `name` among the outputs of `dag`: the filter column, named after its own
/// expression.
void hashOutputPosition(const ActionsDAG & dag, const String & name, SipHash & hash)
{
    const auto & outputs = dag.getOutputs();
    for (size_t i = 0; i < outputs.size(); ++i)
    {
        if (outputs[i]->result_name == name)
        {
            hash.update(i);
            return;
        }
    }
    hash.update(COLUMN_NOT_IN_HEADER);
}

void hashFilter(const ActionsDAG & dag, const String & filter_column_name, bool removes_filter_column, const Block * header, SipHash & hash)
{
    hashActionsDAG(dag, header, hash);
    hashOutputPosition(dag, filter_column_name, hash);
    hash.update(removes_filter_column);
}

void hashAggregates(const AggregateDescriptions & aggregates, const Block * header, SipHash & hash)
{
    hash.update(aggregates.size());
    for (const auto & aggregate : aggregates)
    {
        /// The name without the parameters, which are literals: `quantile(0.9)` and
        /// `quantile(0.5)` are the same choice.
        hashString(aggregate.function->getName(), hash);
        hashColumns(aggregate.argument_names, header, hash);
    }
}

void hashAggregatorParams(const Aggregator::Params & params, const Block * header, SipHash & hash)
{
    hashColumns(params.keys, header, hash);
    hashAggregates(params.aggregates, header, hash);
    hash.update(params.overflow_row);
    hash.update(params.only_merge);

    /// The strategies the plan optimization picks for an aggregation that feeds an `ORDER BY ...
    /// LIMIT` or a `HAVING`. Which one is used, and on which keys or aggregates, is a choice; the
    /// limits and the thresholds are literals.
    hash.update(params.bucket_top_k != 0);
    if (params.bucket_top_k)
    {
        hash.update(params.bucket_top_k_ascending);
        hash.update(params.bucket_top_k_rank_index);
    }

    hash.update(params.threshold_top_k.has_value());
    if (params.threshold_top_k)
    {
        hash.update(params.threshold_top_k->ascending);
        hash.update(params.threshold_top_k->aggregate_index);
        hash.update(params.threshold_top_k->bound);
    }

    hash.update(params.top_k.has_value());
    if (params.top_k)
    {
        hash.update(params.top_k->key_columns);
        hash.update(params.top_k->directions.size());
        for (int direction : params.top_k->directions)
            hash.update(direction);
        hash.update(params.top_k->nulls_directions.size());
        for (int nulls_direction : params.top_k->nulls_directions)
            hash.update(nulls_direction);
        hash.update(params.top_k->threshold_tracker != nullptr);
    }

    hash.update(params.having_prefilter_op);
    if (params.having_prefilter_op != Aggregator::Params::HavingPrefilterOp::Disabled)
        hash.update(params.having_prefilter_count_index);
}

void hashGroupingSets(const GroupingSetsParamsList & grouping_sets, const Block * header, SipHash & hash)
{
    hash.update(grouping_sets.size());
    for (const auto & grouping_set : grouping_sets)
    {
        hashColumns(grouping_set.used_keys, header, hash);
        hashColumns(grouping_set.missing_keys, header, hash);
    }
}

void hashJoin(const IJoin & join, const Block * left_header, const Block * right_header, SipHash & hash)
{
    const auto & table_join = join.getTableJoin();
    hashString(join.getName(), hash);
    hash.update(table_join.kind());
    hash.update(table_join.strictness());
    if (table_join.strictness() == JoinStrictness::Asof)
        hash.update(table_join.getAsofInequality());

    hash.update(table_join.getClauses().size());
    for (const auto & clause : table_join.getClauses())
    {
        hashColumns(clause.key_names_left, left_header, hash);
        hashColumns(clause.key_names_right, right_header, hash);
        VectorWithMemoryTracking<size_t> null_safe(clause.nullsafe_compare_key_indexes.begin(), clause.nullsafe_compare_key_indexes.end());
        std::ranges::sort(null_safe);
        for (size_t index : null_safe)
            hash.update(index);

        /// The columns holding the conditions of the clause that read one side only.
        const auto [left_condition, right_condition] = clause.condColumnNames();
        hash.update(!left_condition.empty());
        if (!left_condition.empty())
            hashColumn(left_condition, left_header, hash);
        hash.update(!right_condition.empty());
        if (!right_condition.empty())
            hashColumn(right_condition, right_header, hash);
    }

    /// The columns the join adds from its right side: by position in the right input, like every
    /// other column a step refers to, and by name for a join against a table it reads itself, such as
    /// a `Join` table or a key-value storage, which has no right input and whose columns are those of
    /// the table.
    hash.update(table_join.columnsAddedByJoin().size());
    for (const auto & column : table_join.columnsAddedByJoin())
        hashColumn(column.name, right_header, hash);

    /// A direct join looks the keys up in a key-value storage, which is no step of the plan.
    if (const auto key_value = table_join.getStorageKeyValue())
    {
        hash.update(1);
        if (const auto * storage = dynamic_cast<const IStorage *>(key_value.get()))
            hashStorageID(storage->getStorageID(), hash);
        else if (const auto * dictionary = dynamic_cast<const IDictionary *>(key_value.get()))
            hashStorageID(dictionary->getDictionaryID(), hash);
        else if (const auto * merge_tree = dynamic_cast<const DirectJoinMergeTreeEntity *>(key_value.get()))
            hash.update(hashQueryPlanShape(PlanWalk::of(merge_tree->getLookupPlan(), /*only_built_child_plans=*/ true)));
    }
    else
        hash.update(0);

    /// The condition that reads both sides, such as `l.a < r.b` in an outer join, is evaluated by
    /// the join itself, over the columns of both sides.
    if (const auto & mixed_expression = table_join.getMixedJoinExpression())
    {
        hash.update(1);
        Block both_sides;
        for (const auto * side : {left_header, right_header})
        {
            if (side)
            {
                for (const auto & column : *side)
                    both_sides.insert(column);
            }
        }
        hashActionsDAG(mixed_expression->getActionsDAG(), &both_sides, hash);
    }
    else
        hash.update(0);
}

/// What a source step reads and filters on while reading. The filters run over storage columns, so
/// their inputs are hashed by name.
void hashStep(const SourceStepWithFilter & source, SipHash & hash)
{
    if (const auto & snapshot = source.getStorageSnapshot())
        hashStorageID(snapshot->storage.getStorageID(), hash);

    /// The storage columns it reads. Above the source a column is known by its position only, so
    /// this is what tells `sum(a)` from `sum(b)` over two columns of the same type.
    hashColumns(source.requiredSourceColumns(), nullptr, hash);

    hash.update(source.isQueryWithFinal());

    if (const auto & prewhere = source.getPrewhereInfo())
        hashFilter(prewhere->prewhere_actions, prewhere->prewhere_column_name, prewhere->remove_prewhere_column, nullptr, hash);
    else
        hash.update(0);

    if (const auto & row_level = source.getRowLevelFilter())
        hashFilter(row_level->actions, row_level->column_name, row_level->do_remove_column, nullptr, hash);
    else
        hash.update(0);
}

void hashStep(const ReadFromMergeTree & read, SipHash & hash)
{
    hashStep(static_cast<const SourceStepWithFilter &>(read), hash);

    hashColumns(read.getAllColumnNames(), nullptr, hash);
    hash.update(read.isQueryWithSampling());

    /// A projection is read through the projection's own metadata, which is how the read tells which
    /// projection was chosen.
    const auto metadata = read.getStorageMetadata();
    const auto table_metadata = read.getMergeTreeData().getInMemoryMetadataPtr(read.getContext(), /*bypass_metadata_cache=*/ false);
    for (const auto & projection : table_metadata->projections)
    {
        if (projection.metadata == metadata)
        {
            hashString(projection.name, hash);
            break;
        }
    }

    /// The projection indexes that filter the read of the table itself. The ranges they selected depend
    /// on the data and on the constants, like those of the other indexes below.
    const auto & projection_index_infos = read.getProjectionIndexReadDescription().read_infos;
    hash.update(projection_index_infos.size());
    for (const auto & info : projection_index_infos)
    {
        hashString(info.projection ? info.projection->name : "", hash);
        hash.update(info.prewhere_info != nullptr);
    }

    if (const auto & input_order = read.getInputOrder())
        hash.update(input_order->direction);
    else
        hash.update(0);

    if (const auto & prewhere = read.getDeferredPrewhereInfo())
        hashFilter(prewhere->prewhere_actions, prewhere->prewhere_column_name, prewhere->remove_prewhere_column, nullptr, hash);
    else
        hash.update(0);

    if (const auto & row_level = read.getDeferredRowLevelFilter())
        hashFilter(row_level->actions, row_level->column_name, row_level->do_remove_column, nullptr, hash);
    else
        hash.update(0);

    /// Which indexes the filter can use. What they selected depends on the data and on the
    /// constants, so it is left out, as are the conditions themselves, which hold the constants.
    if (const auto & indexes = read.getIndexes())
    {
        hash.update(indexes->key_condition != nullptr);
        hash.update(indexes->minmax_idx_condition != nullptr);
        hash.update(indexes->partition_pruner && !indexes->partition_pruner->isUseless());
        hash.update(indexes->use_skip_indexes);
        hash.update(indexes->skip_indexes.useful_indices.size());
        for (const auto & skip_index : indexes->skip_indexes.useful_indices)
            hashString(skip_index.index->index.name, hash);
        if (indexes->skip_indexes.skip_index_for_top_k_filtering)
            hashString(indexes->skip_indexes.skip_index_for_top_k_filtering->index.name, hash);
    }
    else
        hash.update(0);
}

/// The expressions of `INTERPOLATE`: their inputs are the columns of the step's input, under an
/// alias, and their results replace columns of it.
void hashInterpolate(const InterpolateDescription & interpolate, const Block * header, SipHash & hash)
{
    Block actions_header;
    for (const auto * input : interpolate.actions.getInputs())
        actions_header.insert({nullptr, input->result_type, input->result_name});
    hashActionsDAG(interpolate.actions, &actions_header, hash);

    /// Which column of the input each input of the expressions is.
    for (const auto * input : interpolate.actions.getInputs())
    {
        const auto it = std::ranges::find_if(
            interpolate.required_columns_map, [&](const auto & column) { return column.second.name == input->result_name; });
        if (it != interpolate.required_columns_map.end())
            hashColumn(it->first, header, hash);
        else
            hashColumn(input->result_name, header, hash);
    }

    hash.update(interpolate.result_columns_order.size());
    for (const auto & result : interpolate.result_columns_order)
        hashColumn(result, header, hash);
}

void hashOutputNames(const IQueryPlanStep & step, SipHash & hash)
{
    const auto & output_header = step.getOutputHeader();
    hash.update(output_header ? output_header->columns() : 0);
    if (output_header)
    {
        for (const auto & column : *output_header)
            hashString(column.name, hash);
    }
}

void hashOutputTypes(const IQueryPlanStep & step, SipHash & hash)
{
    const auto & output_header = step.getOutputHeader();
    hash.update(output_header ? output_header->columns() : 0);
    if (output_header)
    {
        for (const auto & column : *output_header)
            hashResultType(*column.type, hash);
    }
}

/// The header of the first input of a step, by whose columns the step's own columns are identified.
const Block * firstInputHeader(const IQueryPlanStep & step)
{
    const auto & input_headers = step.getInputHeaders();
    return input_headers.empty() ? nullptr : input_headers.front().get();
}

/// What was chosen for a step of each type, apart from its name and its children, which
/// `hashAnyStep` and `hashNode` hash.

void hashStep(const ExpressionStep & expression, SipHash & hash)
{
    hashActionsDAG(expression.getExpression(), firstInputHeader(expression), hash);
}

void hashStep(const FilterStep & filter, SipHash & hash)
{
    hashFilter(filter.getExpression(), filter.getFilterColumnName(), filter.removesFilterColumn(), firstInputHeader(filter), hash);
}

void hashStep(const TotalsHavingStep & totals_having, SipHash & hash)
{
    if (const auto * dag = totals_having.getActions())
        hashFilter(*dag, totals_having.getFilterColumnName(), false, firstInputHeader(totals_having), hash);
    else
        hash.update(0);

    /// Which groups the totals include, against the `HAVING` above; the threshold of the `auto` modes
    /// is a setting's number.
    hash.update(totals_having.getTotalsMode());
    hash.update(totals_having.hasOverflowRow());
}

void hashStep(const ArrayJoinStep & array_join, SipHash & hash)
{
    const Block * header = firstInputHeader(array_join);
    hashColumns(array_join.getColumns(), header, hash);
    hash.update(array_join.isLeft());
    hash.update(array_join.isUnaligned());
    if (const auto & element_filter = array_join.getElementFilter())
        hashFilter(*element_filter, array_join.getElementFilterColumnName(), false, header, hash);
    else
        hash.update(0);
}

void hashStep(const AggregatingStep & aggregating, SipHash & hash)
{
    const Block * header = firstInputHeader(aggregating);
    hashAggregatorParams(aggregating.getParams(), header, hash);
    hashGroupingSets(aggregating.getGroupingSetsParamsList(), header, hash);
    hash.update(aggregating.isFinal());
    hash.update(aggregating.isGroupByUseNulls());
    hash.update(aggregating.inOrder());
    hash.update(aggregating.explicitSortingRequired());
    /// `isMergingSkipped` is left out: it follows from the parts the index analysis selected, so
    /// a filter whose constant selects no part turns it on, as the selected parts themselves are
    /// left out (see `hashStep` of `ReadFromMergeTree`).
}

void hashStep(const MergingAggregatedStep & merging_aggregated, SipHash & hash)
{
    const Block * header = firstInputHeader(merging_aggregated);
    hashAggregatorParams(merging_aggregated.getParams(), header, hash);
    hashGroupingSets(merging_aggregated.getGroupingSetsParamsList(), header, hash);
}

void hashStep(const SortingStep & sorting, SipHash & hash)
{
    const Block * header = firstInputHeader(sorting);

    /// The limit pushed into the sort is a literal, but whether there is one is a choice.
    hash.update(sorting.getType());
    hashSortDescription(sorting.getSortDescription(), header, hash);
    hashSortDescription(sorting.getPartitionByDescription(), header, hash);
    hash.update(sorting.isPartialTopN());

    /// The `LIMIT BY` applied to each sorted stream; the number of rows per group is a literal.
    hash.update(sorting.hasLimitByHint());
    if (sorting.hasLimitByHint())
    {
        hashColumns(sorting.getLimitByColumns(), header, hash);
        hash.update(sorting.isLimitByAlwaysReadTillEnd());
    }
}

void hashStep(const FillingStep & filling, SipHash & hash)
{
    const Block * header = firstInputHeader(filling);

    /// Which columns are filled; the bounds and the steps of `WITH FILL` are literals.
    hashSortDescription(filling.getSortDescription(), header, hash);
    if (const auto & interpolate = filling.getInterpolateDescription())
    {
        hash.update(1);
        hashInterpolate(*interpolate, header, hash);
    }
    else
        hash.update(0);
}

void hashStep(const LimitStep & limit, SipHash & hash)
{
    /// The limit and the offset are literals.
    hash.update(limit.withTies());
    hash.update(limit.alwaysReadTillEnd());
}

void hashStep(const LimitByStep & limit_by, SipHash & hash)
{
    hashColumns(limit_by.getColumns(), firstInputHeader(limit_by), hash);
    hash.update(limit_by.isStreamMergingSkipped());
}

void hashStep(const CreatingSetStep & creating_set, SipHash & hash)
{
    hash.update(creating_set.isPreliminaryDistinct());
}

void hashStep(const DistinctStep & distinct, SipHash & hash)
{
    const Block * header = firstInputHeader(distinct);
    hashColumns(distinct.getColumnNames(), header, hash);
    hash.update(distinct.isPreliminary());
    hash.update(distinct.isParallelDistinct());
    hash.update(distinct.isStreamMergingSkipped());
    hash.update(distinct.isDeduplicationSkipped());
    hash.update(distinct.preservesInputOrder());
    hashSortDescription(distinct.getSortDescription(), header, hash);
}

void hashStep(const WindowStep & window, SipHash & hash)
{
    const Block * header = firstInputHeader(window);
    const auto & description = window.getWindowDescription();
    hashSortDescription(description.partition_by, header, hash);
    hashSortDescription(description.order_by, header, hash);
    /// The boundaries' offsets are literals; their kinds are not.
    hash.update(description.frame.type);
    hash.update(description.frame.begin_type);
    hash.update(description.frame.begin_preceding);
    hash.update(description.frame.end_type);
    hash.update(description.frame.end_preceding);

    hash.update(window.getWindowFunctions().size());
    for (const auto & function : window.getWindowFunctions())
    {
        hashString(function.getFunctionName(), hash);
        hashColumns(function.argument_names, header, hash);
    }
}

void hashStep(const IntersectOrExceptStep & intersect_or_except, SipHash & hash)
{
    hash.update(intersect_or_except.getOperator());
}

void hashStep(const JoinStep & join, SipHash & hash)
{
    const auto & input_headers = join.getInputHeaders();
    const Block * right_header = input_headers.size() > 1 ? input_headers[1].get() : nullptr;
    hashJoin(*join.getJoin(), firstInputHeader(join), right_header, hash);
    hash.update(join.swap_streams);
}

void hashStep(const InequalityJoinStep & inequality_join, SipHash & hash)
{
    hash.update(inequality_join.getQueryKind());
    hash.update(inequality_join.getQueryStrictness());
    hash.update(inequality_join.areInputsSortedByFirstKey());
    for (const auto & condition : inequality_join.getConditions())
    {
        hash.update(condition.op);
        hash.update(condition.left_key_position);
        hash.update(condition.right_key_position);
    }
    if (const auto & residual = inequality_join.getResidual())
    {
        hash.update(1);
        hashExpressionOverBothSides(*residual->actions, residual->inputs, hash);
    }
    else
        hash.update(0);
}

void hashStep(const BlockNestedLoopJoinStep & nested_loop_join, SipHash & hash)
{
    hash.update(nested_loop_join.getKind());
    hash.update(nested_loop_join.getStrictness());
    const auto & predicate = nested_loop_join.getPredicate();
    hashExpressionOverBothSides(*predicate.actions, predicate.inputs, hash);
}

void hashStep(const FilledJoinStep & filled_join, SipHash & hash)
{
    /// The right side is a table that is already filled, such as a `Join` engine table, and
    /// its keys are names of its columns.
    hashJoin(*filled_join.getJoin(), firstInputHeader(filled_join), nullptr, hash);

    /// The right side is no step of the plan, so its table is hashed here.
    const auto storage_join = filled_join.getJoin()->getTableJoin().getStorageJoin();
    hash.update(storage_join != nullptr);
    if (storage_join)
        hashStorageID(storage_join->getStorageID(), hash);
}

void hashStep(const ReadFromStorageStep & read_from_storage, SipHash & hash)
{
    /// The columns it produces are columns of the table, which no literal names.
    hashStorageID(read_from_storage.getStorage()->getStorageID(), hash);
    hashOutputNames(read_from_storage, hash);
}

void hashStep(const ReadFromStorageLogStep & read_from_log, SipHash & hash)
{
    hashStorageID(read_from_log.getStorageSnapshot()->storage.getStorageID(), hash);
    hashOutputNames(read_from_log, hash);
}

void hashStep(const ReadFromRemote & read_from_remote, SipHash & hash)
{
    /// The plan is the initiator's: what the shards run is not part of it, so not of its hash
    /// either. A remote read is a leaf, hashed by the tables the shards read, how far they run
    /// the query, and the types of what they send, which are named after their expressions.
    hash.update(read_from_remote.getStage());
    hashStorageID(read_from_remote.getMainTable(), hash);
    hash.update(read_from_remote.getShards().size());
    for (const auto & shard : read_from_remote.getShards())
        hashStorageID(shard.main_table, hash);
    hashOutputTypes(read_from_remote, hash);
}

void hashStep(const ReadFromPreparedSource & prepared_source, SipHash & hash)
{
    /// Such as the aggregates read from the statistics of the parts: the columns it produces are
    /// what tells `sum(a)` from `sum(b)`, and they are named after columns of the table.
    hashOutputNames(prepared_source, hash);
    hash.update(prepared_source.getSourceTable().has_value());
    if (const auto & source_table = prepared_source.getSourceTable())
        hashStorageID(*source_table, hash);
}

/// A sealed view hides its plan, so it is a leaf hashed by the view and the columns it produces.
void hashSealedView(const IQueryPlanStep & read, const StorageID & view_id, SipHash & hash)
{
    hashStorageID(view_id, hash);
    hashOutputNames(read, hash);
}

/// Any other source: the columns it produces.
void hashOtherSource(const IQueryPlanStep & source, SipHash & hash)
{
    hashOutputNames(source, hash);
}

/// The choices made for one step, apart from its children: its name, and what `hashStep` of its
/// type hashes. A step of a type without a `hashStep` hashes as its name only.
void hashAnyStep(const IQueryPlanStep & step, SipHash & hash)
{
    hashString(step.getName(), hash);

    if (const auto * expression = typeid_cast<const ExpressionStep *>(&step))
        hashStep(*expression, hash);
    else if (const auto * filter = typeid_cast<const FilterStep *>(&step))
        hashStep(*filter, hash);
    else if (const auto * totals_having = typeid_cast<const TotalsHavingStep *>(&step))
        hashStep(*totals_having, hash);
    else if (const auto * array_join = typeid_cast<const ArrayJoinStep *>(&step))
        hashStep(*array_join, hash);
    else if (const auto * aggregating = typeid_cast<const AggregatingStep *>(&step))
        hashStep(*aggregating, hash);
    else if (const auto * merging_aggregated = typeid_cast<const MergingAggregatedStep *>(&step))
        hashStep(*merging_aggregated, hash);
    else if (const auto * sorting = typeid_cast<const SortingStep *>(&step))
        hashStep(*sorting, hash);
    else if (const auto * filling = typeid_cast<const FillingStep *>(&step))
        hashStep(*filling, hash);
    else if (const auto * limit = typeid_cast<const LimitStep *>(&step))
        hashStep(*limit, hash);
    else if (const auto * limit_by = typeid_cast<const LimitByStep *>(&step))
        hashStep(*limit_by, hash);
    else if (const auto * creating_set = typeid_cast<const CreatingSetStep *>(&step))
        hashStep(*creating_set, hash);
    else if (const auto * distinct = typeid_cast<const DistinctStep *>(&step))
        hashStep(*distinct, hash);
    else if (const auto * window = typeid_cast<const WindowStep *>(&step))
        hashStep(*window, hash);
    else if (const auto * intersect_or_except = typeid_cast<const IntersectOrExceptStep *>(&step))
        hashStep(*intersect_or_except, hash);
    else if (const auto * join = typeid_cast<const JoinStep *>(&step))
        hashStep(*join, hash);
    else if (const auto * inequality_join = typeid_cast<const InequalityJoinStep *>(&step))
        hashStep(*inequality_join, hash);
    else if (const auto * nested_loop_join = typeid_cast<const BlockNestedLoopJoinStep *>(&step))
        hashStep(*nested_loop_join, hash);
    else if (const auto * filled_join = typeid_cast<const FilledJoinStep *>(&step))
        hashStep(*filled_join, hash);
    else if (const auto * read_from_merge_tree = typeid_cast<const ReadFromMergeTree *>(&step))
        hashStep(*read_from_merge_tree, hash);
    else if (const auto * source = dynamic_cast<const SourceStepWithFilter *>(&step))
        hashStep(*source, hash);
    else if (const auto * read_from_storage = typeid_cast<const ReadFromStorageStep *>(&step))
        hashStep(*read_from_storage, hash);
    else if (const auto * read_from_log = typeid_cast<const ReadFromStorageLogStep *>(&step))
        hashStep(*read_from_log, hash);
    else if (const auto * read_from_remote = typeid_cast<const ReadFromRemote *>(&step))
        hashStep(*read_from_remote, hash);
    else if (const auto * prepared_source = dynamic_cast<const ReadFromPreparedSource *>(&step))
        hashStep(*prepared_source, hash);
    else if (const auto * sealed_view = StorageView::tryGetSealedViewID(step))
        hashSealedView(step, *sealed_view, hash);
    else if (step.getInputHeaders().empty())
        hashOtherSource(step, hash);
}

}

UInt64 hashQueryPlanShape(const PlanWalk & walk)
{
    if (walk.steps.empty())
        return 0;

    UnorderedMapWithMemoryTracking<UInt64, const VisitedStep *> steps_by_id;
    for (const auto & visited : walk.steps)
        steps_by_id.emplace(visited.id, &visited);

    /// The hash of the subtree under each step: the step's own choices, then the hashes of its
    /// children and of the roots of the child plans it holds, in the order the walk lists them. A
    /// child plan held by several steps is hashed once.
    UnorderedMapWithMemoryTracking<UInt64, UInt64> hashes;

    struct Frame
    {
        const VisitedStep * step = nullptr;
        size_t next_child = 0;
    };

    StackWithMemoryTracking<Frame> stack;
    stack.push({.step = steps_by_id.at(walk.root_id)});
    while (!stack.empty())
    {
        auto & frame = stack.top();
        if (frame.next_child < frame.step->children.size())
        {
            const UInt64 child = frame.step->children[frame.next_child++];
            if (!hashes.contains(child))
                stack.push({.step = steps_by_id.at(child)});
            continue;
        }

        VectorWithMemoryTracking<UInt64> child_hashes;
        child_hashes.reserve(frame.step->children.size());
        for (UInt64 child : frame.step->children)
            child_hashes.push_back(hashes.at(child));

        /// The first input of `CreatingSetsStep` is the main query, the others build its sets, in the
        /// order of a map keyed by a hash of their subqueries, literals included; a literal must not
        /// reorder them.
        if (typeid_cast<const CreatingSetsStep *>(frame.step->step) && child_hashes.size() > 2)
            std::sort(child_hashes.begin() + 1, child_hashes.end());

        SipHash hash;
        hashAnyStep(*frame.step->step, hash);
        hash.update(child_hashes.size());
        for (UInt64 child_hash : child_hashes)
            hash.update(child_hash);
        hashes.emplace(frame.step->id, hash.get64());
        stack.pop();
    }

    return hashes.at(walk.root_id);
}

String formatQueryPlanShapeHash(UInt64 hash)
{
    return fmt::format("{:016x}", hash);
}

}
