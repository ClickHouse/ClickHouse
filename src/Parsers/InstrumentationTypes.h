#pragma once

#include <base/types.h>

namespace DB::Instrumentation
{

/// Where the handler of `SYSTEM INSTRUMENT ADD` runs.
enum class EntryType : UInt8
{
    ENTRY,
    EXIT,
    ENTRY_AND_EXIT
};

/// `ALL` as the instrumentation point of `SYSTEM INSTRUMENT REMOVE`.
struct All {};

}
