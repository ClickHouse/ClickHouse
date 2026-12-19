#pragma once

#include <base/types.h>

namespace DB
{

class IQueryPlanStep;
class QueryFoldedConstantsCache;

namespace QueryPlanOptimizations
{

/// A hash of everything that `step` does: for a read, what `calculateHashTableCacheKeys` hashes of it (the table, the
/// columns, the modifiers and the filters); for any other step, its serialized form, with all its parameters. Unlike the
/// cache keys, no step is left out as transparent, so two steps hash the same only if they do the same. It does not
/// include the inputs of the step.
UInt64 calculateStepContentHash(const IQueryPlanStep & step, const QueryFoldedConstantsCache * folded_constants);

}

}
