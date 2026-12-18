#pragma once

#include <AggregateFunctions/IAggregateFunction_fwd.h>
#include <Core/Field.h>
#include <Functions/UserDefined/UserDefinedWebAssembly.h>

namespace DB
{

struct Settings;

/// Creates the aggregate function object for a `CREATE AGGREGATE FUNCTION ... LANGUAGE WASM` definition.
/// The object owns its WebAssembly instances and reads their limits from `settings`.
AggregateFunctionPtr createAggregateFunctionUserDefinedWasm(
    const String & name,
    UserDefinedWebAssemblyAggregateFunctionPtr definition,
    const DataTypes & argument_types,
    const Array & parameters,
    const Settings & settings);

}
