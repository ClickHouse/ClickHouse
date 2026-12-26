#pragma once
#include <DataTypes/IDataType_fwd.h>
#include <memory>

namespace DB
{

class IFunctionOverloadResolver;
using FunctionOverloadResolverPtr = std::shared_ptr<IFunctionOverloadResolver>;

FunctionOverloadResolverPtr createInternalFunctionHasOverloadResolver();

/// `has`, `notHas` and the other array searches compare the needle with an element or a map key.
bool arrayIndexDependsOnTimeZone(const DataTypes & arguments);

}
