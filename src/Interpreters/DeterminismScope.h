#pragma once

#include <base/types.h>

namespace DB
{

/// Where a function that counts as deterministic must give the same result for the same arguments.
enum class DeterminismScope : uint8_t
{
    /// In every query and on every server: `now` is not deterministic.
    AnyRun,
    /// In one query: `now` is deterministic, `rowNumberInAllBlocks` is not.
    OneQuery,
};

}
