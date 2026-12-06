#pragma once

#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Analyzer/IQueryTreeNode.h>
#include <DataTypes/IDataType.h>

namespace DB
{

struct Array;

/// `constant_nodes`, if given, receives the constant of each parameter with its type, to read the parameters through the types of the arguments.
Array getAggregateFunctionParametersArray(
    const ASTPtr & expression_list,
    const std::string & error_context,
    ContextPtr context,
    QueryTreeNodes * constant_nodes = nullptr);

void getAggregateFunctionNameAndParametersArray(
    const std::string & aggregate_function_name_with_params,
    std::string & aggregate_function_name,
    Array & aggregate_function_parameters,
    const std::string & error_context,
    ContextPtr context,
    const DataTypes * argument_types = nullptr);

}
