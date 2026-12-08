#pragma once

#include <Analyzer/IQueryTreeNode.h>


namespace DB
{

class ASTQueryParameter;
class FunctionNode;

/// A query parameter `{name:Type}` of a view definition is analyzed as a function that returns `Type`.
/// It is not a constant, so it is rejected where a constant is required.
QueryTreeNodePtr makeQueryParameterPlaceholder(const ASTQueryParameter & query_parameter);

bool isQueryParameterPlaceholder(const FunctionNode & function_node);

}
