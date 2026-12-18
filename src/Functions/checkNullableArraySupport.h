#pragma once

#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/IDataType.h>

namespace DB
{

/// The experimental type `Nullable(Array)` is supported by a few functions so far. These throw `NOT_IMPLEMENTED` if
/// `function_name` is not one of them and one of the arguments, or the result if given, has a type that holds one.
/// `IFunctionOverloadResolver::build` and `getLambdaArgumentTypes` call them for every function; a resolver that
/// overrides `build` must call them itself.
void checkNullableArraySupport(const String & function_name, const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type);
void checkNullableArraySupport(const String & function_name, const DataTypes & argument_types);

}
