#include <Interpreters/ExplainedTensorFunctions.h>

#if USE_TENSOR_ENGINE

#include <Analyzer/FunctionNode.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedArray.h>
#include <DataTypes/DataTypeFunction.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/TensorGraph.h>
#include <Functions/TensorLayout.h>
#include <Functions/TensorOperators.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Common/CurrentThread.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/typeid_cast.h>

#include <algorithm>


namespace DB
{

namespace Setting
{
    extern const SettingsBool fuse_tensor_functions;
    extern const SettingsBool fuse_tensor_functions_of_arrays;
}

namespace
{

/// Not the functions of arrays, which Tensor Engine computes only as a part of a graph of several functions.
bool isComputedByTensorEngine(const String & function_name, const DataTypes & arguments)
{
    if (function_name == "einsum")
        return arguments.size() > 1 && !typeid_cast<const DataTypeFunction *>(arguments[1].get());
    if (function_name == "plus" || function_name == "multiply")
        return std::ranges::any_of(arguments, isTensorType);
    return false;
}

class DescribedExecutableFunction final : public IExecutableFunction
{
public:
    explicit DescribedExecutableFunction(String name_) : name(std::move(name_)) { }

    String getName() const override { return name; }
    bool useDefaultImplementationForNulls() const override { return false; }
    /// The result must not look like a known constant.
    bool useDefaultImplementationForConstants() const override { return false; }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName &, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        return result_type->createColumn()->cloneResized(input_rows_count);
    }

private:
    const String name;
};

class DescribedFunction final : public IFunctionBase
{
public:
    explicit DescribedFunction(FunctionBasePtr function_) : function(std::move(function_)) { }

    String getName() const override { return function->getName(); }
    void updateHash(SipHash & hash) const override { function->updateHash(hash); }
    const DataTypes & getArgumentTypes() const override { return function->getArgumentTypes(); }
    const DataTypePtr & getResultType() const override { return function->getResultType(); }
    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName &) const override { return std::make_unique<DescribedExecutableFunction>(getName()); }

    bool isSuitableForConstantFolding() const override { return false; }
    bool isDeterministic() const override { return function->isDeterministic(); }
    bool isDeterministicInScopeOfQuery() const override { return function->isDeterministicInScopeOfQuery(); }
    bool isExpensive() const override { return function->isExpensive(); }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & arguments) const override
    {
        return function->isSuitableForShortCircuitArgumentsExecution(arguments);
    }

private:
    const FunctionBasePtr function;
};

bool hasArrayOfFloats(const DataTypePtr & type)
{
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(type.get()))
        return std::ranges::any_of(tuple->getElements(), hasArrayOfFloats);
    const auto shape = tryGetTensorShape(type);
    return shape && TensorLayout::isSupportedElementType(shape->element_type);
}

/// Functions that only pass tensors on. A subquery that reads weights usually has no others.
bool isComputation(const String & function_name)
{
    static constexpr std::string_view names[]
        = {"CAST", "_CAST", "tuple", "tupleElement", "assumeNotNull", "toNullable", "identity", "__scalarSubqueryResult", "__getScalar",
           "materialize", "toTypeName", "isNull", "isNotNull", "length"};
    return std::ranges::find(names, function_name) == std::end(names);
}

/// The operators of a function that is not a part of a graph of several functions. Empty for functions that do not call Tensor Engine.
String getOperators(const ActionsDAG::Node & node)
{
    const IFunctionBase * base = node.function_base.get();
    const auto * function = dynamic_cast<const ITensorEngineFunction *>(base);
    if (!function)
        if (const auto * adaptor = typeid_cast<const FunctionToFunctionBaseAdaptor *>(base))
            function = dynamic_cast<const ITensorEngineFunction *>(adaptor->getFunction().get());
    if (function)
        return describeTensorOperators(function->getGraphText());

    const String name = base->getName();
    if (!isComputedByTensorEngine(name, base->getArgumentTypes()))
        return {};

    ColumnsWithTypeAndName arguments;
    for (const auto * child : node.children)
        arguments.emplace_back(child->column, child->result_type, child->result_name);
    auto operation = tryGetTensorOperation(name, arguments, node.result_type, /*allow_arrays=*/ true);
    /// For example, the sizes of the arrays of `einsum` are known only from the values.
    if (!operation)
        return name;
    const size_t num_operands = arguments.size() - (operation->einsum ? 1 : 0);
    TensorGraphText text;
    for (size_t i = 0; i < num_operands; ++i)
    {
        operation->operands.push_back(i);
        text.values.push_back(fmt::format("v{}", i));
    }
    TensorOperations operations;
    operations.push_back(std::move(*operation));
    formatTensorOperations(operations, TypeIndex::Float32, text);
    return describeTensorOperators(fmt::format("(graph (let* ({}) (output {})))", text.bindings, text.values.back()));
}

void addCalls(const ActionsDAG & source, bool fuse, bool with_arrays, VectorWithMemoryTracking<TensorEngineCall> & calls)
{
    auto actions_dag = source.clone();
    if (fuse)
        actions_dag.fuseTensorFunctions(with_arrays, {}, nullptr);

    for (const auto & node : actions_dag.getNodes())
    {
        if (const auto * constant = node.column ? typeid_cast<const ColumnConst *>(node.column.get()) : nullptr)
        {
            const auto * column = typeid_cast<const ColumnFunction *>(&constant->getDataColumn());
            if (const auto * lambda = column ? typeid_cast<const FunctionExpression *>(column->getFunction().get()) : nullptr)
                addCalls(lambda->getActionsDAGForSemanticAnalysis(), fuse, with_arrays, calls);
            continue;
        }
        if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base)
            continue;
        if (const auto * lambda = typeid_cast<const FunctionCapture *>(node.function_base.get()))
            addCalls(lambda->getActionsDAGForSemanticAnalysis(), fuse, with_arrays, calls);
        else if (auto operators = getOperators(node); !operators.empty())
            calls.push_back({node.result_name, std::move(operators)});
    }
}

}

void ExplainedSubqueries::add(Subquery subquery)
{
    if (std::ranges::none_of(subqueries, [&](const auto & other) { return other->hash == subquery.hash; }))
        subqueries.push_back(std::make_unique<Subquery>(std::move(subquery)));
}

FunctionBasePtr describeOnly(FunctionBasePtr function, const ColumnsWithTypeAndName & arguments)
{
    DataTypes types;
    for (const auto & argument : arguments)
        types.push_back(argument.type);
    if (!isComputedByTensorEngine(function->getName(), types))
        return function;
    return std::make_shared<DescribedFunction>(std::move(function));
}

bool callsTensorEngine(const IQueryTreeNode & root)
{
    VectorWithMemoryTracking<const IQueryTreeNode *> stack{&root};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        for (const auto & child : node->getChildren())
            if (child)
                stack.push_back(child.get());

        const auto * function_node = node->as<FunctionNode>();
        if (!function_node || !function_node->getFunction())
            continue;
        const auto & function = *function_node->getFunction();
        const String name = function.getName();
        const auto & types = function.getArgumentTypes();
        /// Any computation with tensors can become a part of a graph. It does not matter here if it does not.
        if (isComputedByTensorEngine(name, types) || (name == "arrayFold" && hasArrayOfFloats(function.getResultType()))
            || (isComputation(name) && std::ranges::any_of(types, isTensorInputType)))
            return true;
    }
    return false;
}

bool callsTensorEngine(const QueryPlan & plan)
{
    VectorWithMemoryTracking<const QueryPlan::Node *> stack{plan.getRootNode()};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        if (!getTensorEngineCalls(*node->step).empty())
            return true;
        for (const auto * child : node->children)
            stack.push_back(child);
    }
    return false;
}

VectorWithMemoryTracking<TensorEngineCall> getTensorEngineCalls(const ActionsDAG & actions_dag)
{
    const auto context = CurrentThread::tryGetQueryContext();
    VectorWithMemoryTracking<TensorEngineCall> calls;
    addCalls(
        actions_dag, context && context->getSettingsRef()[Setting::fuse_tensor_functions],
        context && context->getSettingsRef()[Setting::fuse_tensor_functions_of_arrays], calls);
    return calls;
}

VectorWithMemoryTracking<TensorEngineCall> getTensorEngineCalls(const IQueryPlanStep & step)
{
    if (const auto * expression = typeid_cast<const ExpressionStep *>(&step))
        return getTensorEngineCalls(expression->getExpression());
    if (const auto * filter = typeid_cast<const FilterStep *>(&step))
        return getTensorEngineCalls(filter->getExpression());

    VectorWithMemoryTracking<TensorEngineCall> calls;
    if (const auto * source = dynamic_cast<const SourceStepWithFilterBase *>(&step))
    {
        if (const auto row_level_filter = source->getRowLevelFilter())
            calls = getTensorEngineCalls(row_level_filter->actions);
        if (const auto prewhere_info = source->getPrewhereInfo())
            std::ranges::move(getTensorEngineCalls(prewhere_info->prewhere_actions), std::back_inserter(calls));
    }
    return calls;
}

}

#endif
