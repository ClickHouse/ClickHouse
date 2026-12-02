#include <Functions/FunctionsConversionWrappers.h>

namespace DB::detail
{

template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeBFloat16>(const DataTypePtr &, const DataTypeBFloat16 *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeFloat32>(const DataTypePtr &, const DataTypeFloat32 *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeFloat64>(const DataTypePtr &, const DataTypeFloat64 *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeUUID>(const DataTypePtr &, const DataTypeUUID *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeIPv4>(const DataTypePtr &, const DataTypeIPv4 *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeIPv6>(const DataTypePtr &, const DataTypeIPv6 *, bool) const;

}
