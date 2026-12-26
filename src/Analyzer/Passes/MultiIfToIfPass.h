#pragma once

#include <Analyzer/IQueryTreePass.h>
#include <Core/ColumnsWithTypeAndName.h>

namespace DB
{

struct Settings;

class IFunctionBase;
using FunctionBasePtr = std::shared_ptr<const IFunctionBase>;

/// The `if` that `MultiIfToIfPass` puts in place of a `multiIf` with these arguments and result type,
/// or nullptr if the pass keeps the `multiIf`.
FunctionBasePtr tryGetIfForMultiIf(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, const Settings & settings);

/** Convert `multiIf` with single condition into `if`.
  *
  * Example: SELECT multiIf(x, 1, 0);
  * Result: SELECT if(x, 1, 0);
  */
class MultiIfToIfPass final : public IQueryTreePass
{
public:
    String getName() override { return "MultiIfToIf"; }

    String getDescription() override { return "Optimize multiIf with single condition to if."; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;

};

}
