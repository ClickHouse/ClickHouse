#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Pushes constant-key `Map` element/membership lookups (`arrayElement`, `has`, `mapContainsKey`)
  * into table `ALIAS` column expressions (`mapFilter`, `mapApply`, `mapUpdate`, `if`, `multiIf`, literal `map`)
  * and inline `map`/`mapUpdate` expressions over constants and columns of the current table,
  * while preserving `SELECT` privilege checks on the original referenced columns and aliases.
  *
  * Enabled with setting `optimize_map_alias_pushdown`.
  */
class AliasMapPushdownPass final : public IQueryTreePass
{
public:
    String getName() override { return "AliasMapPushdown"; }

    String getDescription() override
    {
        return "Push constant-key Map lookups into ALIAS column expressions and inline map/mapUpdate calls";
    }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
