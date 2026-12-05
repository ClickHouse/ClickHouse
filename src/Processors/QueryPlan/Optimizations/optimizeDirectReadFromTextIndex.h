#pragma once

namespace DB
{

class ActionsDAG;

namespace QueryPlanOptimizations
{

/// Returns true if `dag` has a text-search function that the text index transforms rewrite.
bool hasTextSearchFunction(const ActionsDAG & dag);

}

}
