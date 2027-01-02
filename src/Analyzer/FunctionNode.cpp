#include <Analyzer/FunctionNode.h>

#include <Columns/ColumnConst.h>

#include <Common/SipHash.h>
#include <Common/FieldVisitorToString.h>
#include <Common/StringUtils.h>
#include <Common/typeid_cast.h>

#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>

#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeSet.h>
#include <DataTypes/DataTypeTuple.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>

#include <Functions/IFunction.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <WindowFunctions/IGeneralWindowFunction.h>

#include <Analyzer/Utils.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/Resolve/FunctionCompositionRewrite.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

FunctionNode::FunctionNode(String function_name_)
    : IQueryTreeNode(QueryTreeNodeType::FUNCTION, children_size)
    , function_name(std::move(function_name_))
{
    children[parameters_child_index] = std::make_shared<ListNode>();
    children[arguments_child_index] = std::make_shared<ListNode>();
}

const DataTypes & FunctionNode::getArgumentTypes() const
{
    if (!function)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
        "Function {} is not resolved",
        function_name);
    return function->getArgumentTypes();
}

ColumnsWithTypeAndName FunctionNode::getArgumentColumns() const
{
    const auto & arguments = getArguments().getNodes();
    size_t arguments_size = arguments.size();

    ColumnsWithTypeAndName argument_columns;
    argument_columns.reserve(arguments.size());

    for (size_t i = 0; i < arguments_size; ++i)
    {
        const auto & argument = arguments[i];

        ColumnWithTypeAndName argument_column;

        auto * constant = argument->as<ConstantNode>();
        if (isNameOfInFunction(function_name) && i == 1)
        {
            argument_column.type = make_intrusive<DataTypeSet>();
            if (constant)
            {
                /// Created but not filled for the analysis during function resolution.
                FutureSetPtr empty_set;
                argument_column.column = ColumnConst::create(ColumnSet::create(1, empty_set), 1);
            }
        }
        else
            argument_column.type = argument->getResultType();

        if (constant && !isNotCreatable(argument_column.type))
            argument_column.column = constant->getColumn();

        argument_columns.push_back(std::move(argument_column));
    }

    return argument_columns;
}

AggregateFunctionPtr  FunctionNode::getAggregateFunction() const
{
    if (kind != FunctionKind::AGGREGATE)
        return {};
    return std::static_pointer_cast<const IAggregateFunction>(function);
}

GeneralWindowFunctionPtr FunctionNode::getWindowFunction() const
{
    if (kind != FunctionKind::WINDOW)
        return {};
    return std::static_pointer_cast<const IGeneralWindowFunction>(function);
}

void FunctionNode::resolveAsFunction(FunctionBasePtr function_value)
{
    function_name = function_value->getName();
    function = std::move(function_value);
    kind = FunctionKind::ORDINARY;
    nulls_action = NullsAction::EMPTY;
}

void FunctionNode::resolveAsAggregateFunction(AggregateFunctionPtr aggregate_function_value)
{
    function_name = aggregate_function_value->getName();
    function = std::move(aggregate_function_value);
    kind = FunctionKind::AGGREGATE;
    /**  When the function is resolved, we do not need the nulls action anymore.
      * The only thing that the nulls action does is map from one function to another.
      * Thus, the nulls action is encoded in the function name and does not make sense anymore.
      * Keeping the nulls action may lead to incorrect comparison of functions, e.g., count() and count() IGNORE NULLS are the same function.
      */
    nulls_action = NullsAction::EMPTY;
}

void FunctionNode::resolveAsWindowFunction(GeneralWindowFunctionPtr window_function_value)
{
    if (!hasWindow())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Trying to resolve FunctionNode without window definition as a window function {}", window_function_value->getName());
    function_name = window_function_value->getName();
    function = std::move(window_function_value);
    kind = FunctionKind::WINDOW;
    nulls_action = NullsAction::EMPTY;
}

void FunctionNode::dumpTreeImpl(WriteBuffer & buffer, FormatState & format_state, size_t indent) const
{
    buffer << std::string(indent, ' ') << "FUNCTION id: " << format_state.getNodeId(this);

    if (hasAlias())
        buffer << ", alias: " << getAlias();

    buffer << ", function_name: " << function_name;

    std::string function_type = "ordinary";
    if (isAggregationCall())
        function_type = "aggregate";
    else if (isWindowCall())
        function_type = "window";

    buffer << ", function_type: " << function_type;

    if (nulls_action == NullsAction::RESPECT_NULLS)
        buffer << ", nulls_action : RESPECT_NULLS";
    else if (nulls_action == NullsAction::IGNORE_NULLS)
        buffer << ", nulls_action : IGNORE_NULLS";

    if (function)
    {
        buffer << ", result_type: " + getResultType()->getName();
        if (!isAggregationCall() && !isWindowCall() && getFunction()->isSpatialPredicate())
            buffer << ", is_spatial_predicate: true";
    }

    const auto & parameters = getParameters();
    if (!parameters.getNodes().empty())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "PARAMETERS\n";
        parameters.dumpTreeImpl(buffer, format_state, indent + 4);
    }

    const auto & arguments = getArguments();
    if (!arguments.getNodes().empty())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "ARGUMENTS\n";
        arguments.dumpTreeImpl(buffer, format_state, indent + 4);
    }

    if (hasWindow())
    {
        buffer << '\n' << std::string(indent + 2, ' ') << "WINDOW\n";
        getWindowNode()->dumpTreeImpl(buffer, format_state, indent + 4);
    }
}

bool FunctionNode::isEqualImpl(const IQueryTreeNode & rhs, CompareOptions /*compare_options*/) const
{
    const auto & rhs_typed = assert_cast<const FunctionNode &>(rhs);
    if (function_name != rhs_typed.function_name || kind != rhs_typed.kind || nulls_action != rhs_typed.nulls_action)
        return false;

    /// is_operator is ignored here because it affects only AST formatting, except for the function
    /// composition operator `f | g`: the operator and an ordinary call to a function of the same
    /// name are different expressions.
    if (function_name == function_composition_name && is_operator != rhs_typed.is_operator)
        return false;

    if (isResolved() != rhs_typed.isResolved())
        return false;
    if (!isResolved())
        return true;

    auto lhs_result_type = getResultType();
    auto rhs_result_type = rhs.getResultType();

    if (lhs_result_type && rhs_result_type && !lhs_result_type->equals(*rhs_result_type))
        return false;
    if (lhs_result_type && !rhs_result_type)
        return false;
    if (!lhs_result_type && rhs_result_type)
        return false;

    return true;
}

void FunctionNode::updateTreeHashImpl(HashState & hash_state, CompareOptions /*compare_options*/) const
{
    hash_state.update(function_name.size());
    hash_state.update(function_name);
    hash_state.update(kind == FunctionKind::ORDINARY);
    hash_state.update(kind == FunctionKind::AGGREGATE);
    hash_state.update(kind == FunctionKind::WINDOW);
    hash_state.update(nulls_action);

    /// is_operator is ignored here because it affects only AST formatting, except for the function
    /// composition operator, see `isEqualImpl`.
    if (function_name == function_composition_name)
        hash_state.update(is_operator);

    if (!isResolved())
        return;

    if (auto result_type = getResultType())
        result_type->updateHash(hash_state);
}

QueryTreeNodePtr FunctionNode::cloneImpl() const
{
    auto result_function = std::make_shared<FunctionNode>(function_name);

    /** This is valid for clone method to reuse same function pointers
      * because ordinary functions or aggregate functions must be stateless.
      */
    result_function->function = function;
    result_function->kind = kind;
    result_function->nulls_action = nulls_action;
    result_function->wrap_with_nullable = wrap_with_nullable;
    result_function->is_operator = is_operator;

    return result_function;
}

namespace
{

/// The names that the function writes for its arguments, index-aligned with them. An empty name is not written.
/// A `tuple` needs all of them or none, so none is returned if the reader would lower-case one of them (`ignore_case`).
std::optional<Names> getWrittenArgumentNames(const FunctionNode & function_node, bool ignore_case)
{
    auto function = function_node.getFunction();
    if (!function)
        return {};

    if (auto used_names = function->getUsedArgumentNames())
        return used_names;

    if (function->getName() == "tuple")
    {
        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(function->getResultType().get());
        if (!tuple_type || !tuple_type->hasExplicitNames())
            return {};

        const auto & names = tuple_type->getElementNames();
        if (!ignore_case || std::ranges::all_of(names, [](const String & name) { return toLowerCopyASCII(name) == name; }))
            return names;
    }

    return {};
}

}

ASTPtr FunctionNode::toASTImpl(const ConvertToASTOptions & options) const
{
    auto function_ast = make_intrusive<ASTFunction>();

    function_ast->name = function_name;
    function_ast->setNullsAction(nulls_action);
    /// Table functions are `TableFunctionNode`, so `not` here is boolean NOT
    function_ast->setIsOperator(is_operator || function_name == "not");

    if (isWindowCall())
    {
        function_ast->setIsWindowFunction(true);
        function_ast->setKind(ASTFunction::Kind::WINDOW_FUNCTION);
    }

    const auto & arguments = getArguments();
    auto new_options = options;
    const auto & argument_nodes = arguments.getNodes();
    /// To avoid surrounding constants with several internal casts.
    if (function_name == "_CAST" && !argument_nodes.empty() && argument_nodes[0]->getNodeType() == QueryTreeNodeType::CONSTANT)
        new_options.add_cast_for_constants = false;

    const auto & parameters = getParameters();
    if (!parameters.getNodes().empty())
    {
        function_ast->children.push_back(parameters.toAST(new_options));
        function_ast->parameters = function_ast->children.back();
    }

    /// We have to avoid cast for second argument of `IN` functions - it can be a quite big
    /// tuple, and adding a type may significantly increase query size.
    /// It should be safe because set type for `column IN tuple` is deduced from `column` type.
    if (isNameOfInFunction(function_name) && argument_nodes.size() > 1 && argument_nodes[1]->getNodeType() == QueryTreeNodeType::CONSTANT
        && !static_cast<const ConstantNode *>(argument_nodes[1].get())->hasSourceExpression()
        && !isArray(argument_nodes[1]->getResultType()))
    {
        auto expression_list_ast = make_intrusive<ASTExpressionList>();

        expression_list_ast->children.push_back(argument_nodes[0]->toAST(new_options));

        auto arg_options = new_options;
        arg_options.add_cast_for_constants = false;
        expression_list_ast->children.push_back(argument_nodes[1]->toAST(arg_options));

        function_ast->children.push_back(expression_list_ast);
    }
    else
        function_ast->children.push_back(arguments.toAST(new_options));

    function_ast->arguments = function_ast->children.back();

    if (options.argument_name_aliases)
    {
        const auto argument_names = getWrittenArgumentNames(*this, options.ignore_case);
        auto & argument_asts = function_ast->arguments->children;
        if (argument_names && argument_names->size() == argument_asts.size())
        {
            for (size_t i = 0; i < argument_asts.size(); ++i)
            {
                const auto & name = (*argument_names)[i];
                auto * argument_with_alias = dynamic_cast<ASTWithAlias *>(argument_asts[i].get());
                if (name.empty() || !argument_with_alias || !argument_with_alias->alias.empty())
                    continue;

                const auto * identifier = argument_asts[i]->as<ASTIdentifier>();
                if (identifier && identifier->name() == name)
                    continue;

                argument_with_alias->setAlias(name);
                options.argument_name_aliases->push_back(
                    {.argument = argument_asts[i], .function = function_ast, .ignore_case = options.ignore_case});
            }
        }
    }

    auto window_node = getWindowNode();
    if (window_node)
    {
        if (auto * identifier_node = window_node->as<IdentifierNode>())
            function_ast->window_name = identifier_node->getIdentifier().getFullName();
        else
        {
            function_ast->children.push_back(window_node->toAST(new_options));
            function_ast->window_definition = function_ast->children.back();
        }
    }

    return function_ast;
}

}
