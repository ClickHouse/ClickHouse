#pragma once

#include <Interpreters/Context_fwd.h>

#include <memory>
#include <string>

namespace DB
{

/// Identity of an enabled `AS MATERIALIZED` declaration within one build of a view's query tree.
/// Unlike the origin in the stored AST, this object is never shared by separate view invocations.
struct ExpandedCTE
{
    /// Same-named declarations in sibling operands can share only after resolution.
    struct Siblings
    {
    };

    std::string name;
    std::shared_ptr<const Siblings> siblings;
};

using ExpandedCTEPtr = std::shared_ptr<const ExpandedCTE>;

class IQueryTreeNode;
using QueryTreeNodePtr = std::shared_ptr<IQueryTreeNode>;

/// Replace compatible expanded references with readers of a shared temporary table after resolution.
void materializeExpandedCTEs(QueryTreeNodePtr & node, const ContextPtr & context);

}
