#pragma once

#include <base/types.h>

namespace DB
{

class IQueryPlanStep;
class QueryFoldedConstantsCache;

namespace QueryPlanOptimizations
{

/// A hash of everything that `step` does: for a read, what `calculateHashTableCacheKeys` hashes of it (the columns, the
/// modifiers and the filters), with the table by its name, not its UUID, so a copy of the table with the same name and
/// definition on another server hashes the same; for any other step, its serialized form, with all its parameters. Unlike the
/// cache keys, no step is left out as transparent, so two steps hash the same only if they do the same. It does not
/// include the inputs of the step. The predicates and expressions of reads, filters and expressions count with all their
/// constant values, also those over 1 KiB that the cache keys leave out. With `folded_constants` a constant folded from
/// a non-deterministic expression (`now()`) counts as that expression, so the hash is the same in every execution.
UInt64 calculateStepContentHash(const IQueryPlanStep & step, const QueryFoldedConstantsCache * folded_constants);

}

}
