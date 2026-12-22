#include <Analyzer/Resolve/ReplaceColumnsVisitor.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/LambdaNode.h>
#include <DataTypes/DataTypeFunction.h>
#include <Functions/FunctionFactory.h>
#include <Common/assert_cast.h>

#include <algorithm>

namespace DB
{

void ReplaceColumnsVisitor::visitImpl(QueryTreeNodePtr & node)
{
    if (auto replacement_node = findTransitiveReplacement(node, replacement_map))
        node = replacement_node;

    if (auto * function_node = node->as<FunctionNode>(); function_node && function_node->isResolved())
    {
        visitLambdaArguments(*function_node);
        rerunFunctionResolve(function_node, context);
    }
    else if (auto * column_node = node->as<ColumnNode>())
    {
        /// A lambda parameter has the type its lambda is bound with.
        auto column_source = column_node->getColumnSourceOrNull();
        if (const auto * lambda_arguments = column_source ? column_source->as<LambdaArgumentsNode>() : nullptr)
        {
            const auto & names = lambda_arguments->getNames();
            const auto & types = lambda_arguments->getTypes();
            auto it = std::ranges::find(names, column_node->getColumnName());
            if (it != names.end() && types.size() == names.size())
                column_node->setColumnType(types[it - names.begin()]);
        }
    }
}

void ReplaceColumnsVisitor::visitLambdaArguments(FunctionNode & function_node)
{
    auto & arguments = function_node.getArguments().getNodes();
    if (!function_node.isOrdinaryCall()
        || std::ranges::none_of(arguments, [](const auto & argument) { return argument->getNodeType() == QueryTreeNodeType::LAMBDA; }))
        return;

    DataTypes argument_types;
    argument_types.reserve(arguments.size());
    for (const auto & argument : arguments)
    {
        if (const auto * lambda_node = argument->as<LambdaNode>())
            argument_types.push_back(make_intrusive<DataTypeFunction>(DataTypes(lambda_node->getArguments().getNames().size(), nullptr), nullptr));
        else
            argument_types.push_back(argument->getResultType());
    }

    FunctionFactory::instance().get(function_node.getFunctionName(), context)->getLambdaArgumentTypes(argument_types);

    for (size_t i = 0; i < arguments.size(); ++i)
    {
        auto * lambda_node = arguments[i]->as<LambdaNode>();
        if (!lambda_node)
            continue;

        const auto & lambda_argument_types = assert_cast<const DataTypeFunction &>(*argument_types[i]).getArgumentTypes();
        lambda_node->getArguments().resolve(lambda_argument_types);
        visit(arguments[i]);
        lambda_node->resolve(make_intrusive<DataTypeFunction>(lambda_argument_types, lambda_node->getExpression()->getResultType()));
    }
}

}
