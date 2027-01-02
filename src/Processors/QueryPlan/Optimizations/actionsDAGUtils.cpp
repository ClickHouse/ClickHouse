#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>

#include <Core/Block.h>
#include <Core/Field.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <Functions/indexHint.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnSet.h>
#include <Core/SortDescription.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Utils.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>

#include <ranges>
#include <stack>
#include <fmt/ranges.h>
#include <Common/StackWithMemoryTracking.h>

namespace DB::ErrorCodes
{

extern const int LOGICAL_ERROR;

}

namespace DB
{
/// A NULL constant argument makes the default implementation for NULLs return a constant NULL, which is not strictly monotonic.
static bool hasNullConstantArgument(const ActionsDAG::Node & node)
{
    return std::ranges::any_of(node.children, [](const ActionsDAG::Node * child) { return child->column && child->column->onlyNull(); });
}

using InputNameMap = UnorderedMapWithMemoryTracking<std::string_view, std::string_view>;

static MatchedTrees::Matches matchTreesImpl(
    const ActionsDAG::NodeRawConstPtrs & inner_dag,
    const ActionsDAG & outer_dag,
    bool check_monotonicity,
    size_t max_size_for_sets_from_tuple_to_compare,
    const InputNameMap * outer_to_inner_input_names);

static bool constantsMatch(
    const IColumn & inner, const IDataType & inner_type, const IColumn & outer, const IDataType & outer_type, size_t max_set_size);

/// `formatRow` and `formatRowNoNewline` write the names of their arguments into the result.
static bool readsArgumentNames(const ActionsDAG & lambda_dag)
{
    for (const auto & node : lambda_dag.getNodes())
    {
        if (node.type != ActionsDAG::ActionType::FUNCTION)
            continue;

        const auto name = node.function_base->getName();
        if (name == "formatRow" || name == "formatRowNoNewline")
            return true;

        const auto * capture = typeid_cast<const FunctionCapture *>(node.function_base.get());
        if (capture && readsArgumentNames(capture->getActionsDAGForSemanticAnalysis()))
            return true;
    }
    return false;
}

bool usesOtherImplicitTimeZone(const ActionsDAG & dag)
{
    const auto & time_zone = DateLUT::instance().getTimeZone();
    return std::ranges::any_of(dag.getNodes(), [&](const ActionsDAG::Node & node)
    {
        if (node.type == ActionsDAG::ActionType::INPUT)
            return false;
        if (hasImplicitTimeZoneOtherThan(*node.result_type, time_zone))
            return true;
        const auto * capture = typeid_cast<const FunctionCapture *>(node.function_base.get());
        return capture && usesOtherImplicitTimeZone(capture->getActionsDAGForSemanticAnalysis());
    });
}

/// A lambda's name is only its signature; its body is in its own DAG.
static bool lambdaBodiesMatch(
    const LambdaCapture & inner,
    const ActionsDAG & inner_dag,
    const LambdaCapture & outer,
    const ActionsDAG & outer_dag,
    size_t max_set_size)
{
    if (inner.captured_names.size() != outer.captured_names.size() || inner.captured_types.size() != outer.captured_types.size()
        || inner.lambda_arguments.size() != outer.lambda_arguments.size() || !inner.return_type->equals(*outer.return_type))
        return false;

    InputNameMap outer_to_inner_input_names;
    for (size_t i = 0; i < inner.captured_names.size(); ++i)
    {
        if (!inner.captured_types[i]->equals(*outer.captured_types[i]))
            return false;
        outer_to_inner_input_names.emplace(outer.captured_names[i], inner.captured_names[i]);
    }

    const bool compare_argument_names = readsArgumentNames(outer_dag);
    for (auto inner_it = inner.lambda_arguments.begin(), outer_it = outer.lambda_arguments.begin(); inner_it != inner.lambda_arguments.end();
         ++inner_it, ++outer_it)
    {
        if (!inner_it->type->equals(*outer_it->type) || (compare_argument_names && inner_it->name != outer_it->name))
            return false;
        outer_to_inner_input_names.emplace(outer_it->name, inner_it->name);
    }

    const auto * inner_body = inner_dag.tryFindInOutputs(inner.return_name);
    const auto * outer_body = outer_dag.tryFindInOutputs(outer.return_name);
    if (!inner_body || !outer_body)
        return false;

    auto matches = matchTreesImpl({inner_body}, outer_dag, /*check_monotonicity=*/false, max_set_size, &outer_to_inner_input_names);
    auto it = matches.find(outer_body);
    return it != matches.end() && it->second.node == inner_body && !it->second.monotonicity;
}

static bool capturedLambdasMatch(const ActionsDAG::Node & inner, const ActionsDAG::Node & outer, size_t max_set_size)
{
    const auto * inner_capture = typeid_cast<const FunctionCapture *>(inner.function_base.get());
    const auto * outer_capture = typeid_cast<const FunctionCapture *>(outer.function_base.get());
    if (!inner_capture && !outer_capture)
        return true;
    if (!inner_capture || !outer_capture)
        return false;

    return lambdaBodiesMatch(
        inner_capture->getCapture(),
        inner_capture->getActionsDAGForSemanticAnalysis(),
        outer_capture->getCapture(),
        outer_capture->getActionsDAGForSemanticAnalysis(),
        max_set_size);
}

static const IColumn & unwrapConstColumn(const ColumnPtr & column)
{
    if (const auto * column_const = typeid_cast<const ColumnConst *>(column.get()))
        return column_const->getDataColumn();
    return *column;
}

static bool foldedLambdasMatch(const IColumn & inner, const IColumn & outer, size_t max_set_size)
{
    const auto * inner_function = typeid_cast<const ColumnFunction *>(&inner);
    const auto * outer_function = typeid_cast<const ColumnFunction *>(&outer);
    if (!inner_function || !outer_function)
        return false;

    const auto * inner_expression = typeid_cast<const FunctionExpression *>(inner_function->getFunction().get());
    const auto * outer_expression = typeid_cast<const FunctionExpression *>(outer_function->getFunction().get());
    if (!inner_expression || !outer_expression)
        return false;

    const auto & inner_captured = inner_function->getCapturedColumns();
    const auto & outer_captured = outer_function->getCapturedColumns();
    if (inner_captured.size() != outer_captured.size())
        return false;

    for (size_t i = 0; i < inner_captured.size(); ++i)
        if (!constantsMatch(unwrapConstColumn(inner_captured[i].column), *inner_captured[i].type,
                unwrapConstColumn(outer_captured[i].column), *outer_captured[i].type, max_set_size))
            return false;

    return lambdaBodiesMatch(
        inner_expression->getCapture(),
        inner_expression->getActionsDAGForSemanticAnalysis(),
        outer_expression->getCapture(),
        outer_expression->getActionsDAGForSemanticAnalysis(),
        max_set_size);
}

static bool constantsMatch(
    const IColumn & inner, const IDataType & inner_type, const IColumn & outer, const IDataType & outer_type, size_t max_set_size)
{
    if (!inner_type.equals(outer_type) || !haveSameImplicitTimeZones(inner_type, outer_type))
        return false;

    if (const auto * inner_set = typeid_cast<const ColumnSet *>(&inner))
    {
        /// `ColumnSet::operator[]` returns an empty `Field{}` regardless of
        /// set contents, so `getField()` cannot distinguish different
        /// `IN`-clause sets. Compare two `FutureSetFromTuple` sets by content
        /// hash (computed order-independently in its constructor) when both
        /// fit under the size limit. Subquery/storage sets fall through to
        /// non-matching: their content isn't known at planning time, and
        /// matching them structurally here would be unsound.
        const auto * outer_set = typeid_cast<const ColumnSet *>(&outer);
        if (!outer_set || max_set_size == 0)
            return false;

        const auto inner_future_set = inner_set->getData();
        const auto outer_future_set = outer_set->getData();
        const auto * inner_tuple = typeid_cast<const FutureSetFromTuple *>(inner_future_set.get());
        const auto * outer_tuple = typeid_cast<const FutureSetFromTuple *>(outer_future_set.get());
        if (!inner_tuple || !outer_tuple)
            return false;

        const size_t inner_rows = inner_tuple->get()->getTotalRowCount();
        const size_t outer_rows = outer_tuple->get()->getTotalRowCount();
        /// Sizes are deduplicated counts; different sizes ⇒ different
        /// contents, so skip hashing in that case.
        if (inner_rows != outer_rows || inner_rows > max_set_size)
            return false;

        return inner_tuple->getContentHash() == outer_tuple->getContentHash();
    }

    if (typeid_cast<const ColumnFunction *>(&inner) || typeid_cast<const ColumnFunction *>(&outer))
        return foldedLambdasMatch(inner, outer, max_set_size);

    /// Not `Field` equality: it is true for `0.` and `-0.`, and for the values of other types in `Dynamic`, e.g. `toUInt8(1)` and
    /// `toUInt64(1)`. A function can give other results for them, e.g. `cityHash64`.
    return isSameValue(inner, inner_type, 0, outer, outer_type, 0);
}

MatchedTrees::Matches matchTrees(
    const ActionsDAG::NodeRawConstPtrs & inner_dag,
    const ActionsDAG & outer_dag,
    bool check_monotonicity,
    size_t max_size_for_sets_from_tuple_to_compare)
{
    return matchTreesImpl(
        inner_dag, outer_dag, check_monotonicity, max_size_for_sets_from_tuple_to_compare, /*outer_to_inner_input_names=*/nullptr);
}

const ActionsDAG::Node * skipAliases(const ActionsDAG::Node * node)
{
    while (node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.front();
    return node;
}

static MatchedTrees::Matches matchTreesImpl(
    const ActionsDAG::NodeRawConstPtrs & inner_dag,
    const ActionsDAG & outer_dag,
    bool check_monotonicity,
    size_t max_size_for_sets_from_tuple_to_compare,
    const InputNameMap * outer_to_inner_input_names)
{
    using Parents = SetWithMemoryTracking<const ActionsDAG::Node *>;
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, Parents> inner_parents;
    UnorderedMapWithMemoryTracking<std::string_view, const ActionsDAG::Node *> inner_inputs;

    {
        StackWithMemoryTracking<const ActionsDAG::Node *> stack;
        for (const auto * out : inner_dag)
        {
            if (inner_parents.contains(out))
                continue;

            stack.push(out);
            inner_parents.emplace(out, Parents());
            while (!stack.empty())
            {
                const auto * node = stack.top();
                stack.pop();

                if (node->type == ActionsDAG::ActionType::INPUT)
                    inner_inputs.emplace(node->result_name, node);

                for (const auto * child : node->children)
                {
                    child = skipAliases(child);
                    auto [it, inserted] = inner_parents.emplace(child, Parents());
                    it->second.emplace(node);

                    if (inserted)
                        stack.push(child);
                }
            }
        }
    }

    struct Frame
    {
        const ActionsDAG::Node * node;
        ActionsDAG::NodeRawConstPtrs mapped_children;
    };

    MatchedTrees::Matches matches;
    StackWithMemoryTracking<Frame> stack;

    for (const auto & node : outer_dag.getNodes())
    {
        if (matches.contains(&node))
            continue;

        stack.push(Frame{&node, {}});
        while (!stack.empty())
        {
            auto & frame = stack.top();
            frame.mapped_children.reserve(frame.node->children.size());

            while (frame.mapped_children.size() < frame.node->children.size())
            {
                const auto * child = frame.node->children[frame.mapped_children.size()];
                auto it = matches.find(child);
                if (it == matches.end())
                {
                    /// If match map does not contain a child, it was not visited.
                    stack.push(Frame{child, {}});
                    break;
                }
                /// A node from found match may be nullptr.
                /// It means that node is visited, but no match was found.
                if (it->second.monotonicity)
                    /// Ignore a match with monotonicity.
                    frame.mapped_children.push_back(nullptr);
                else
                    frame.mapped_children.push_back(it->second.node);

            }

            if (frame.mapped_children.size() < frame.node->children.size())
                continue;

            /// Create an empty match for current node.
            /// match.node will be set if match is found.
            auto & match = matches[frame.node];

            if (frame.node->type == ActionsDAG::ActionType::INPUT)
            {
                std::string_view inner_name = frame.node->result_name;
                bool is_mapped_input = true;
                if (outer_to_inner_input_names)
                {
                    auto name_it = outer_to_inner_input_names->find(inner_name);
                    is_mapped_input = name_it != outer_to_inner_input_names->end();
                    if (is_mapped_input)
                        inner_name = name_it->second;
                }

                const ActionsDAG::Node * mapped = nullptr;
                if (auto it = inner_inputs.find(inner_name); is_mapped_input && it != inner_inputs.end())
                    mapped = it->second;

                match.node = mapped;
            }
            else if (frame.node->type == ActionsDAG::ActionType::ALIAS)
            {
                match = matches[frame.node->children.at(0)];
            }
            else if (frame.node->type == ActionsDAG::ActionType::FUNCTION)
            {
                //std::cerr << "... Processing " << frame.node->function_base->getName() << std::endl;

                bool found_all_children = true;
                const ActionsDAG::Node * any_child = nullptr;
                size_t num_children = frame.node->children.size();
                for (size_t i = 0; i < num_children; ++i)
                {
                    if (frame.mapped_children[i])
                        any_child = frame.mapped_children[i];
                    else if (!frame.node->children[i]->column)
                        found_all_children = false;
                }

                if (found_all_children && any_child)
                {
                    Parents container;
                    Parents * intersection = &inner_parents[any_child];

                    if (frame.mapped_children.size() > 1)
                    {
                        VectorWithMemoryTracking<Parents *> other_parents;
                        size_t mapped_children_size = frame.mapped_children.size();
                        other_parents.reserve(mapped_children_size);
                        for (size_t i = 1; i < mapped_children_size; ++i)
                            if (frame.mapped_children[i])
                                other_parents.push_back(&inner_parents[frame.mapped_children[i]]);

                        for (const auto * parent : *intersection)
                        {
                            bool is_common = true;
                            for (const auto * set : other_parents)
                            {
                                if (!set->contains(parent))
                                {
                                    is_common = false;
                                    break;
                                }
                            }

                            if (is_common)
                                container.insert(parent);
                        }

                        intersection = &container;
                    }

                    //std::cerr << ".. Candidate parents " << intersection->size() << std::endl;

                    if (!intersection->empty())
                    {
                        auto func_name = frame.node->function_base->getName();
                        for (const auto * parent : *intersection)
                        {
                            //std::cerr << ".. candidate " << parent->result_name << std::endl;
                            /// One function name resolves to different result types depending on the settings
                            /// the DAG was built with, and differently-typed results are not one calculation. Neither are the
                            /// results in other implicit time zones, which `IDataType::equals` ignores.
                            /// The same structure gives the same value for a function that reads the names of its arguments only
                            /// with the same names. The bodies of lambdas are compared by `capturedLambdasMatch`.
                            if (parent->type == ActionsDAG::ActionType::FUNCTION && func_name == parent->function_base->getName()
                                && parent->result_type->equals(*frame.node->result_type)
                                && haveSameImplicitTimeZones(*parent->result_type, *frame.node->result_type)
                                && (typeid_cast<const FunctionCapture *>(frame.node->function_base.get())
                                    || haveSameUsedArgumentNames(*frame.node->function_base, *parent->function_base)))
                            {
                                const auto & children = parent->children;
                                if (children.size() == num_children)
                                {
                                    bool all_children_matched = true;
                                    for (size_t i = 0; all_children_matched && i < num_children; ++i)
                                    {
                                        if (frame.mapped_children[i] == nullptr)
                                        {
                                            const auto * inner_col = children[i]->column.get();
                                            const auto * outer_col = frame.node->children[i]->column.get();
                                            all_children_matched = inner_col && outer_col
                                                && constantsMatch(
                                                    inner_col->getDataColumn(),
                                                    *children[i]->result_type,
                                                    outer_col->getDataColumn(),
                                                    *frame.node->children[i]->result_type,
                                                    max_size_for_sets_from_tuple_to_compare);
                                        }
                                        else
                                            all_children_matched = frame.mapped_children[i] == skipAliases(children[i]);
                                    }

                                    if (all_children_matched
                                        && capturedLambdasMatch(*parent, *frame.node, max_size_for_sets_from_tuple_to_compare))
                                    {
                                        match.node = parent;
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }

                if (!match.node && check_monotonicity && frame.node->function_base->hasInformationAboutMonotonicity())
                {
                    size_t num_const_args = 0;
                    const ActionsDAG::Node * monotonic_child = nullptr;
                    for (const auto * child : frame.node->children)
                    {
                        if (child->column)
                            ++num_const_args;
                        else
                            monotonic_child = child;
                    }

                    if (monotonic_child && num_const_args + 1 == frame.node->children.size())
                    {
                        const auto & child_match = matches[monotonic_child];
                        if (child_match.node)
                        {
                            auto info = frame.node->function_base->getMonotonicityForRange(*monotonic_child->result_type, {}, {});
                            if (info.is_monotonic)
                            {
                                MatchedTrees::Monotonicity monotonicity;
                                monotonicity.direction *= info.is_positive ? 1 : -1;
                                monotonicity.strict = info.is_strict && !hasNullConstantArgument(*frame.node);
                                monotonicity.child_match = &child_match;
                                monotonicity.child_node = monotonic_child;

                                if (child_match.monotonicity)
                                {
                                    monotonicity.direction *= child_match.monotonicity->direction;
                                    if (!child_match.monotonicity->strict)
                                        monotonicity.strict = false;
                                }

                                match.node = child_match.node;
                                match.monotonicity = monotonicity;
                            }
                        }
                    }
                }
            }

            stack.pop();
        }
    }

    return matches;
}


struct PossiblyMonotonicChain
{
    const ActionsDAG::Node * input_node = nullptr;
    VectorWithMemoryTracking<size_t> non_const_arg_pos;
    bool changes_order = false;
    bool is_strict = true;
};

/// Build a chain of functions which may be monotonic.
static PossiblyMonotonicChain buildPossiblyMonitinicChain(const ActionsDAG::Node * node)
{
    VectorWithMemoryTracking<size_t> chain;

    while (node->type != ActionsDAG::ActionType::INPUT)
    {
        if (node->type == ActionsDAG::ActionType::ALIAS)
        {
            node = node->children.at(0);
            continue;
        }

        if (node->type != ActionsDAG::ActionType::FUNCTION)
            break;

        size_t num_children = node->children.size();
        if (num_children == 0)
            break;

        const auto & func = node->function_base;
        if (!func->hasInformationAboutMonotonicity())
            break;

        std::optional<size_t> non_const_arg;
        for (size_t i = 0; i < num_children; ++i)
        {
            const auto * child = node->children[i];
            if (child->type == ActionsDAG::ActionType::COLUMN)
                continue;

            if (non_const_arg != std::nullopt)
            {
                /// Second non-constant arg
                non_const_arg = {};
                break;
            }

            non_const_arg = i;
        }

        if (non_const_arg == std::nullopt)
            break;

        chain.push_back(*non_const_arg);
        node = node->children[*non_const_arg];
    }

    if (node->type != ActionsDAG::ActionType::INPUT)
        return {};

    return {node, std::move(chain)};
}

/// NULL and NaN are sorted at one end of the stream (see `nulls_direction`), and they stay there only if
/// the function keeps them NULL and NaN. A function whose result cannot be NULL or NaN while its argument
/// can (for example `sign`, which returns 1 for NaN, or `toInt64`) turns them into ordinary values at that
/// end of the stream, so its result is not sorted even if the function is monotonic.
static bool keepsNullAndNaN(const DataTypePtr & argument_type, const DataTypePtr & result_type)
{
    if (isNullableOrLowCardinalityNullable(argument_type) && !isNullableOrLowCardinalityNullable(result_type))
        return false;

    const auto argument = removeLowCardinalityAndNullable(argument_type);
    if (!isFloat(argument))
        return true;

    /// A conversion to `BFloat16` keeps only the high half of a `Float32`, so a NaN whose payload is
    /// in the low half (for example a signaling NaN) becomes an infinity.
    const auto result = removeLowCardinalityAndNullable(result_type);
    return isFloat(result) && (!WhichDataType(result).isBFloat16() || WhichDataType(argument).isBFloat16());
}

/// `Decimal` and `Interval` are stored as signed integers, so they have the same minimum as `Int*`.
static bool isStoredAsSignedInteger(const DataTypePtr & type)
{
    return isInt(type) || isDecimal(type) || isInterval(type);
}

/// The range of the argument is not known here, so it can include the minimum of a signed integer type.
/// A decreasing function such as `negate` maps it to itself if the result is not wider than the argument
/// (`-x` is `x` for the minimum of `Int64`, `Decimal64` or `IntervalSecond`), and then the result is not sorted.
static bool canOverflowAtMinimum(const DataTypePtr & argument_type, const DataTypePtr & result_type)
{
    const auto argument = removeLowCardinalityAndNullable(argument_type);
    const auto result = removeLowCardinalityAndNullable(result_type);
    return isStoredAsSignedInteger(argument) && (isInteger(result) || isStoredAsSignedInteger(result))
        && result->getSizeOfValueInMemory() <= argument->getSizeOfValueInMemory();
}

/// Check whether all the function in chain are monotonic
static bool isMonotonicChain(const ActionsDAG::Node * node, PossiblyMonotonicChain & chain)
{
    auto it = chain.non_const_arg_pos.begin();
    while (node != chain.input_node)
    {
        if (node->type != ActionsDAG::ActionType::FUNCTION)
        {
            node = node->children[0];
            continue;
        }

        size_t pos = *it;
        ++it;

        const auto & type = node->children[pos]->result_type;
        if (!keepsNullAndNaN(type, node->result_type))
            break;

        const Field field{};
        auto monotonicity = node->function_base->getMonotonicityForRange(*type, field, field);
        if (!monotonicity.is_monotonic)
            break;

        if (!monotonicity.is_positive)
        {
            if (canOverflowAtMinimum(type, node->result_type))
                break;
            chain.changes_order = !chain.changes_order;
        }

        chain.is_strict = chain.is_strict && monotonicity.is_strict && !hasNullConstantArgument(*node);

        node = node->children[pos];
    }

    return node == chain.input_node;
}

void applyActionsToSortDescription(
    SortDescription & description,
    const ActionsDAG & dag,
    const ActionsDAG::Node * output_to_skip)
{
    if (description.empty())
        return;

    const size_t descr_size = description.size();

    const auto & inputs = dag.getInputs();
    const size_t num_inputs = inputs.size();

    struct SortColumn
    {
        const ActionsDAG::Node * input = nullptr;
        const ActionsDAG::Node * output = nullptr;
        bool is_monotonic_chain = false;
        bool is_strict = true;
        bool changes_order = false;
    };

    VectorWithMemoryTracking<SortColumn> sort_columns(descr_size);
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> input_to_sort_column;

    {
        UnorderedMapWithMemoryTracking<std::string_view, size_t> desc_name_to_pos;
        for (size_t pos = 0; pos < descr_size; ++pos)
            desc_name_to_pos.emplace(description[pos].column_name, pos);

        for (size_t pos = 0; pos < num_inputs; ++pos)
        {
            auto it = desc_name_to_pos.find(inputs[pos]->result_name);
            if (it != desc_name_to_pos.end() && !sort_columns[it->second].input)
            {
                sort_columns[it->second].input = inputs[pos];
                input_to_sort_column[inputs[pos]] = it->second;
            }
        }
    }

    for (const auto * output : dag.getOutputs())
    {
        if (output == output_to_skip)
            continue;

        /// An output that is not computed from a sort column (a constant, a function of several columns or of
        /// a column the input is not sorted by) says nothing about the sort columns, so it is skipped. Stopping
        /// here instead would keep the order only when the sort columns happen to lead the list of outputs.
        auto chain = buildPossiblyMonitinicChain(output);
        if (!chain.input_node)
            continue;

        auto it = input_to_sort_column.find(chain.input_node);
        if (it == input_to_sort_column.end())
            continue;

        SortColumn & sort_column = sort_columns[it->second];

        /// Already found better chain
        bool has_functions = !chain.non_const_arg_pos.empty();
        bool is_monotonicity_improved = !has_functions && sort_column.is_monotonic_chain;
        if (sort_column.output && !is_monotonicity_improved && sort_column.is_strict)
            continue;

        /// A non-monotonic function of a sort column (e.g. `toMonth(k)`) is unusable as well, but a later
        /// output may still carry the column itself.
        if (has_functions && !isMonotonicChain(output, chain))
            continue;

        bool is_strictness_improved = chain.is_strict && !sort_column.is_strict;
        if (sort_column.output && !is_strictness_improved)
            continue;

        sort_column.output = output;
        sort_column.is_monotonic_chain = has_functions;
        sort_column.changes_order = chain.changes_order;
        sort_column.is_strict = chain.is_strict;
    }

    size_t prefix_size = 0;
    while (prefix_size < descr_size)
    {
        const auto & sort_colunm = sort_columns[prefix_size];

        /// No input is allowed : it means DAG did not use the column.
        if (sort_colunm.input && !sort_colunm.output)
            break;

        auto & descr = description[prefix_size];
        ++prefix_size;

        if (sort_colunm.output)
            descr.column_name = sort_colunm.output->result_name;

        /// A decreasing function keeps NaN/NULL at the same end of the stream,
        /// so their placement relative to the flipped direction flips as well.
        if (sort_colunm.changes_order)
        {
            descr.direction *= -1;
            descr.nulls_direction *= -1;
        }

        if (!sort_colunm.is_strict)
            break;
    }

    description.resize(prefix_size);
}

std::optional<UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *>> resolveMatchedInputs(
    const MatchedTrees::Matches & matches,
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & allowed_inputs,
    const ActionsDAG::NodeRawConstPtrs & nodes,
    const UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> * substitutions)
{
    struct Frame
    {
        const ActionsDAG::Node * node;
        size_t next_child_to_visit = 0;
    };

    StackWithMemoryTracking<Frame> stack;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> new_inputs;

    for (const auto * node : nodes)
    {
        if (visited.contains(node))
            continue;

        stack.push({.node = node});

        while (!stack.empty())
        {
            auto & frame = stack.top();

            if (frame.next_child_to_visit == 0)
            {
                auto jt = matches.find(frame.node);
                if (jt != matches.end())
                {
                    const auto & match = jt->second;
                    if (match.node && !match.monotonicity && allowed_inputs.contains(match.node))
                    {
                        visited.insert(frame.node);
                        new_inputs[frame.node] = match.node;
                        stack.pop();
                        continue;
                    }
                }

                /// The caller computes the node another way, so its children are not needed.
                if (substitutions && substitutions->contains(frame.node))
                {
                    visited.insert(frame.node);
                    stack.pop();
                    continue;
                }
            }

            if (frame.next_child_to_visit < frame.node->children.size())
            {
                stack.push({.node = frame.node->children[frame.next_child_to_visit]});
                ++frame.next_child_to_visit;
                continue;
            }

            /// Not a match and there is no matched child.
            if (frame.node->type == ActionsDAG::ActionType::INPUT)
                return std::nullopt;

            /// Not a match, but all children matched.
            visited.insert(frame.node);
            stack.pop();
        }
    }

    return new_inputs;
}

std::optional<ActionsDAGLineageHop> describeActionsDAGLineageHop(const ActionsDAG::Node & node)
{
    if (node.type == ActionsDAG::ActionType::ALIAS && node.children.size() == 1)
        return ActionsDAGLineageHop{ActionsDAGLineageKind::Identity, 0, true};

    if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base || node.children.empty())
        return {};

    const auto function_name = node.function_base->getName();
    ActionsDAGLineageKind kind{};
    if ((function_name == "materialize" || function_name == "toNullable") && node.children.size() == 1)
        kind = ActionsDAGLineageKind::ValuePreserving;
    else if (function_name == "_CAST" || function_name == "CAST")
        kind = ActionsDAGLineageKind::DistinctValuesBound;
    else if (node.children.size() == 1 && node.function_base->isDeterministic())
        kind = ActionsDAGLineageKind::DistinctValuesBound;
    else
        return {};

    /// NDV counts only non-null values. A hop turning a Nullable first argument into a
    /// non-Nullable result can map NULL to one additional counted value.
    const bool collapses_null
        = isNullableOrLowCardinalityNullable(node.children[0]->result_type) && !isNullableOrLowCardinalityNullable(node.result_type);
    const bool preserves_width = removeLowCardinalityAndNullable(node.result_type)
        ->equals(*removeLowCardinalityAndNullable(node.children[0]->result_type));
    return ActionsDAGLineageHop{kind, collapses_null ? 1u : 0u, preserves_width};
}

bool holdsInputValues(const ActionsDAG::Node & node)
{
    const ActionsDAG::Node * current = &node;
    while (current->type != ActionsDAG::ActionType::INPUT)
    {
        bool passes_values_on = current->type == ActionsDAG::ActionType::ALIAS;
        if (current->type == ActionsDAG::ActionType::FUNCTION && current->function_base)
        {
            const auto & name = current->function_base->getName();
            passes_values_on = name == "_CAST" || name == "CAST" || name == "materialize" || name == "toNullable";
        }
        if (!passes_values_on || current->children.empty())
            return false;
        current = current->children.front();
    }
    return true;
}

VectorWithMemoryTracking<ActionsDAGOutputLineage> traceActionsDAGLineage(const ActionsDAG & actions)
{
    using TraceState = std::optional<ActionsDAGInputLineage>;

    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> input_positions;
    const auto & inputs = actions.getInputs();
    for (size_t input_position = 0; input_position < inputs.size(); ++input_position)
        input_positions[inputs[input_position]] = input_position;

    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, TraceState> traced;
    const auto & outputs = actions.getOutputs();
    for (const auto * output : outputs)
    {
        StackWithMemoryTracking<std::pair<const ActionsDAG::Node *, bool>> nodes_to_process;
        nodes_to_process.push({output, false});
        while (!nodes_to_process.empty())
        {
            auto [node, child_pushed] = nodes_to_process.top();
            if (traced.contains(node))
            {
                nodes_to_process.pop();
                continue;
            }

            if (auto input = input_positions.find(node); input != input_positions.end())
            {
                traced[node] = ActionsDAGInputLineage{input->second, ActionsDAGLineageKind::Identity, 0, true};
                nodes_to_process.pop();
                continue;
            }

            const auto hop = describeActionsDAGLineageHop(*node);
            if (hop && !child_pushed)
            {
                nodes_to_process.top().second = true;
                nodes_to_process.push({node->children[0], false});
                continue;
            }

            TraceState result;
            if (hop)
            {
                const auto & child = traced.at(node->children[0]);
                if (child)
                {
                    ActionsDAGLineageKind kind = ActionsDAGLineageKind::Identity;
                    if (hop->kind == ActionsDAGLineageKind::DistinctValuesBound
                        || child->kind == ActionsDAGLineageKind::DistinctValuesBound)
                        kind = ActionsDAGLineageKind::DistinctValuesBound;
                    else if (hop->kind == ActionsDAGLineageKind::ValuePreserving
                        || child->kind == ActionsDAGLineageKind::ValuePreserving)
                        kind = ActionsDAGLineageKind::ValuePreserving;
                    result = ActionsDAGInputLineage{
                        child->input_position,
                        kind,
                        child->ndv_delta + hop->ndv_delta,
                        child->preserves_width && hop->preserves_width};
                }
            }
            traced[node] = result;
            nodes_to_process.pop();
        }
    }

    VectorWithMemoryTracking<ActionsDAGOutputLineage> result;
    result.reserve(outputs.size());
    for (size_t output_position = 0; output_position < outputs.size(); ++output_position)
        result.push_back({output_position, traced.at(outputs[output_position])});
    return result;
}

ColumnsWithTypeAndName getFunctionArgumentColumns(const ActionsDAG::Node & node)
{
    ColumnsWithTypeAndName arguments;
    arguments.reserve(node.children.size());
    for (const auto & child : node.children)
        arguments.push_back({child->column, child->result_type, child->result_name});
    return arguments;
}

std::optional<HeaderColumnsToInputs> tryMapHeaderColumnsToInputs(const ActionsDAG::NodeRawConstPtrs & inputs, const Block & header)
{
    const auto input_positions = ActionsDAG::bindInputsByNames(inputs, header);

    HeaderColumnsToInputs result;
    result.read_by.resize(header.columns(), HeaderColumnsToInputs::passes_through);
    for (size_t index = 0; index < inputs.size(); ++index)
    {
        if (!input_positions[index])
            return {};

        result.read_by[*input_positions[index]] = index;
    }

    return result;
}

HeaderColumnsToInputs mapHeaderColumnsToInputs(const ActionsDAG::NodeRawConstPtrs & inputs, const Block & header)
{
    auto result = tryMapHeaderColumnsToInputs(inputs, header);
    if (!result)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The header [{}] has no column for some of the DAG's inputs [{}]",
            header.dumpNames(),
            fmt::join(inputs | std::views::transform([](const auto * input) -> const String & { return input->result_name; }), ", "));

    return std::move(*result);
}

bool isInjectiveFunction(const ActionsDAG::Node * node)
{
    if (node->function_base->isInjective(getFunctionArgumentColumns(*node)))
        return true;

    const auto & name = node->function_base->getName();
    if (node->children.size() != 2 || (name != "plus" && name != "minus"))
        return false;

    const auto & left = *node->children[0];
    const auto & right = *node->children[1];
    return plusMinusWithConstantsIsInjective(
        {left.column, left.result_type, left.result_name}, {right.column, right.result_type, right.result_name}, node->result_type);
}

NodeSet removeInjectiveFunctionsFromResultsRecursively(const ActionsDAG & actions)
{
    NodeSet irreducible;
    NodeSet visited;
    for (const auto & node : actions.getOutputs())
        removeInjectiveFunctionsFromResultsRecursively(node, irreducible, visited);
    return irreducible;
}

void removeInjectiveFunctionsFromResultsRecursively(const ActionsDAG::Node * node, NodeSet & irreducible, NodeSet & visited)
{
    if (visited.contains(node))
        return;
    visited.insert(node);

    switch (node->type)
    {
        case ActionsDAG::ActionType::ALIAS:
            chassert(node->children.size() == 1);
            removeInjectiveFunctionsFromResultsRecursively(node->children.at(0), irreducible, visited);
            break;
        case ActionsDAG::ActionType::ARRAY_JOIN:
            /// The result of an ARRAY JOIN is not a per-row function of its child, so it cannot be
            /// reduced any further (see `buildArrayJoinDAG` for how such nodes enter key expressions).
            irreducible.insert(node);
            break;
        case ActionsDAG::ActionType::COLUMN:
            irreducible.insert(node);
            break;
        case ActionsDAG::ActionType::FUNCTION:
            if (!isInjectiveFunction(node))
            {
                irreducible.insert(node);
            }
            else
            {
                for (const auto & child : node->children)
                    removeInjectiveFunctionsFromResultsRecursively(child, irreducible, visited);
            }
            break;
        case ActionsDAG::ActionType::INPUT:
            irreducible.insert(node);
            break;
        case ActionsDAG::ActionType::PLACEHOLDER:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "PLACEHOLDER action node must be removed before query plan optimization");
    }
}

bool allOutputsDependsOnlyOnAllowedNodes(
    const NodeSet & irreducible_nodes, const MatchedTrees::Matches & matches, const ActionsDAG::Node * node, NodeMap & visited)
{
    if (visited.contains(node))
        return visited[node];

    bool res = false;
    /// `matches` maps partition key nodes into nodes in group by actions
    if (matches.contains(node))
    {
        const auto & match = matches.at(node);
        /// Function could be mapped into its argument. In this case .monotonicity != std::nullopt (see matchTrees)
        if (match.node && !match.monotonicity)
            res = irreducible_nodes.contains(match.node);
    }

    if (!res)
    {
        switch (node->type)
        {
            case ActionsDAG::ActionType::ALIAS:
                chassert(node->children.size() == 1);
                res = allOutputsDependsOnlyOnAllowedNodes(irreducible_nodes, matches, node->children.at(0), visited);
                break;
            case ActionsDAG::ActionType::ARRAY_JOIN:
                UNREACHABLE();
            case ActionsDAG::ActionType::COLUMN:
                /// Constants doesn't matter, so let's always consider them matched.
                res = true;
                break;
            case ActionsDAG::ActionType::FUNCTION:
                res = true;
                for (const auto & child : node->children)
                    res &= allOutputsDependsOnlyOnAllowedNodes(irreducible_nodes, matches, child, visited);
                break;
            case ActionsDAG::ActionType::INPUT:
                break;
            case ActionsDAG::ActionType::PLACEHOLDER:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "PLACEHOLDER action node must be removed before query plan optimization");
        }
    }
    visited[node] = res;
    return res;
}

/// Here we check that partition key expression is a deterministic function of the reduced set of group by key nodes.
/// No need to explicitly check that each function is deterministic, because it is a guaranteed property of partition key expression (checked on table creation).
/// So it is left only to check that each key node depends only on the allowed set of nodes (`irreducible_nodes`).
bool allOutputsDependsOnlyOnAllowedNodes(
    const ActionsDAG::NodeRawConstPtrs & key_nodes, const NodeSet & irreducible_nodes, const MatchedTrees::Matches & matches)
{
    NodeMap visited;
    bool res = true;
    for (const auto * node : key_nodes)
        res &= allOutputsDependsOnlyOnAllowedNodes(irreducible_nodes, matches, node, visited);
    return res;
}


VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor> findAppliedRuntimeFilters(const ActionsDAG::Node * predicate)
{
    VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor> res;
    if (!predicate)
        return res;

    /// Decompose the AND chain of the predicate: only a top-level conjunct is guaranteed to
    /// be applied to every row. An `__applyFilter` sitting elsewhere in the DAG — under an
    /// OR or a NOT, or in an unrelated expression computed alongside the filter — must not
    /// be used for pruning.
    VectorWithMemoryTracking<const ActionsDAG::Node *> conjuncts = {predicate};
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> expanded;
    while (!conjuncts.empty())
    {
        const auto * node = conjuncts.back();
        conjuncts.pop_back();

        while (node->type == ActionsDAG::ActionType::ALIAS)
            node = node->children.front();

        if (node->type != ActionsDAG::ActionType::FUNCTION || !node->function_base)
            continue;

        if (node->function_base->getName() == "and")
        {
            if (!expanded.insert(node).second)
                continue;
            conjuncts.insert(conjuncts.end(), node->children.begin(), node->children.end());
            continue;
        }

        if (node->function_base->getName() != "__applyFilter" || node->children.size() != 2)
            continue;

        /// Argument 0: const String label whose VALUE is the runtime filter rendezvous key.
        const auto * label = node->children[0];
        if (!label->column || !isColumnConst(*label->column) || !isString(label->result_type))
            continue;
        String filter_id(label->column->getDataAt(0));

        /// Argument 1: the probe key column, possibly wrapped in at most one CAST and/or aliases
        /// (composing the filter through expression steps turns a renamed key into an alias
        /// of the physical column - looking through it reports the physical name).
        /// A key under nested casts, e.g. `_CAST(CAST(k, 'UInt8'), 'UInt64')`, is not reported: the pruning
        /// predicate applies only one cast, so the inner cast would be lost.
        const auto * key_arg = node->children[1];
        size_t casts = 0;
        const ActionsDAG::Node * cast = nullptr;
        while (!key_arg->children.empty())
        {
            if (key_arg->type == ActionsDAG::ActionType::ALIAS)
                key_arg = key_arg->children.front();
            else if (key_arg->type == ActionsDAG::ActionType::FUNCTION && key_arg->function_base
                     && (key_arg->function_base->getName() == "CAST" || key_arg->function_base->getName() == "_CAST"))
            {
                ++casts;
                cast = key_arg;
                key_arg = key_arg->children.front();
            }
            else
                break;
        }

        /// Only bare key columns are reported. This intentionally excludes the `tuple(key1, key2, ...)`
        /// argument built for multi-key LEFT ANTI joins: that filter has NOT IN semantics, so a positive
        /// IN-set / range predicate derived from it would prune exactly the granules the join must keep.
        /// (Multi-key non-ANTI joins are unaffected: they build one per-column filter per key, and each
        /// is reported here. Single-key ANTI filters reported here stay fail-open at read time:
        /// the negating filter exposes neither recorded key values nor a key range.)
        if (casts > 1)
            continue;

        /// the key as an expression over the columns of the read
        ActionsDAG key_dag;
        const ActionsDAG::Node * key = nullptr;

        /// The global row index of the read, `_part_starting_offset + _part_offset` in either order, is reported
        /// as a global row index key: it is not a column, but granules can be skipped easily using that.
        if (isRuntimeFilterGlobalRowIndex(*key_arg))
        {
            /// the reader finds this key by its name, so the arguments are always in this order (both are UInt64)
            const auto & type = key_arg->children.front()->result_type;
            const auto & part_offset = key_dag.addInput("_part_offset", type);
            const auto & part_starting_offset = key_dag.addInput("_part_starting_offset", type);
            key = &key_dag.addFunction(
                key_arg->function_base, {&part_offset, &part_starting_offset}, String(runtime_filter_global_row_index_node_name));
        }
        else if (key_arg->type == ActionsDAG::ActionType::INPUT)
            key = &key_dag.addInput(key_arg->result_name, key_arg->result_type);
        else
            continue;

        if (cast)
        {
            const auto & type_name = *cast->children.back();
            key = &key_dag.addFunction(
                cast->function_base, {key, &key_dag.addColumn(type_name.column, type_name.result_type, type_name.result_name)}, {});
        }
        key_dag.getOutputs().push_back(key);
        res.emplace_back(std::move(filter_id), std::move(key_dag));
    }

    return res;
}

VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor> findAppliedRuntimeFilters(const ActionsDAG & dag, const String & filter_column_name)
{
    return findAppliedRuntimeFilters(dag.tryFindInOutputs(filter_column_name));
}

using ExpandedTreeSizes = UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t>;
using ImpliedHintInputSizes = UnorderedMapWithMemoryTracking<std::string_view, size_t>;

static void computeExpandedTreeSizes(
    const ActionsDAG::NodeRawConstPtrs & roots, ExpandedTreeSizes & sizes, size_t limit, const ImpliedHintInputSizes * implied_hint_inputs)
{
    const size_t cap = std::min(limit, std::numeric_limits<size_t>::max() / 4) + 1;
    visitNodesPostOrder(
        roots,
        [&](const ActionsDAG::Node * node)
        {
            /// An alias is not a node of the query tree.
            size_t size = node->type == ActionsDAG::ActionType::ALIAS ? 0 : 1;
            for (const auto * child : node->children)
                size = std::min(size + sizes.at(child), cap);

            /// The condition of an `indexHint` is not among its children, but index analysis walks it too.
            const auto * index_hint = node->type == ActionsDAG::ActionType::FUNCTION ? FunctionIndexHint::tryGet(node->function_base) : nullptr;
            if (index_hint)
            {
                const auto & hint_actions = index_hint->getActions();
                if (implied_hint_inputs && index_hint->isImplied())
                    for (const auto * input : hint_actions.getInputs())
                        if (auto it = implied_hint_inputs->find(input->result_name); it != implied_hint_inputs->end())
                            sizes.emplace(input, it->second);

                computeExpandedTreeSizes(hint_actions.getOutputs(), sizes, limit, implied_hint_inputs);
                for (const auto * output : hint_actions.getOutputs())
                    size = std::min(size + sizes.at(output), cap);
            }

            sizes.emplace(node, size);
        },
        [&](const ActionsDAG::Node * node) { return sizes.contains(node); });
}

size_t getExpandedTreeSize(const ActionsDAG::Node & node, size_t limit)
{
    ExpandedTreeSizes sizes;
    computeExpandedTreeSizes({&node}, sizes, limit, nullptr);
    return sizes.at(&node);
}

size_t getExpandedTreeSizeAfterMerge(
    const BoundActions & first, const BoundActions & second, const ActionsDAG::Node & node, size_t limit, std::optional<size_t> removed_first_output)
{
    auto first_outputs = first.dag.getOutputs();
    if (removed_first_output)
        first_outputs.erase(first_outputs.begin() + *removed_first_output);

    ExpandedTreeSizes sizes;
    computeExpandedTreeSizes(first_outputs, sizes, limit, nullptr);

    const auto & second_inputs = second.dag.getInputs();
    for (size_t index = 0; index < second_inputs.size(); ++index)
        if (const auto & position = second.input_positions.at(index); position && *position < first_outputs.size())
            sizes.emplace(second_inputs[index], sizes.at(first_outputs[*position]));

    /// The merge binds the inputs of an implied hint to the outputs of `first` by name.
    ImpliedHintInputSizes implied_hint_inputs;
    for (const auto * output : first_outputs)
        implied_hint_inputs.emplace(output->result_name, sizes.at(output));

    computeExpandedTreeSizes({&node}, sizes, limit, &implied_hint_inputs);
    return sizes.at(&node);
}

VectorWithMemoryTracking<std::pair<const ActionsDAG::Node *, std::string_view>> findApplyFilterCalls(const ActionsDAG & dag)
{
    VectorWithMemoryTracking<std::pair<const ActionsDAG::Node *, std::string_view>> calls;
    for (const auto & node : dag.getNodes())
        if (node.type == ActionsDAG::ActionType::FUNCTION && node.function_base && node.function_base->getName() == "__applyFilter"
            && node.children.size() >= 2)
            if (const auto * label = typeid_cast<const ColumnConst *>(node.children.front()->column.get()))
                calls.emplace_back(&node, label->getDataAt(0));
    return calls;
}

static bool containsCompiledFunction(const ActionsDAG::Node * node, const NameSet * compiled_inputs)
{
    if (node->type == ActionsDAG::ActionType::FUNCTION && node->is_function_compiled)
        return true;

    if (node->type == ActionsDAG::ActionType::INPUT)
        return compiled_inputs && compiled_inputs->contains(node->result_name);

    const auto & children = node->children;
    if (children.empty())
        return false;

    bool result = false;
    for (const auto & child : children)
        result |= containsCompiledFunction(child, compiled_inputs);
    return result;
}

NameSet getColumnsContainCompiledFunction(const ActionsDAG & actions_dag, const NameSet * compiled_inputs)
{
    NameSet result;
    for (const auto * node : actions_dag.getOutputs())
    {
        if (containsCompiledFunction(node, compiled_inputs))
        {
            result.insert(node->result_name);
        }
    }
    return result;
}

}
