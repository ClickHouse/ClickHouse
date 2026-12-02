#include <Functions/FunctionsConversionWrappers.h>

namespace DB::detail
{

template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeUInt8>(const DataTypePtr &, const DataTypeUInt8 *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeUInt16>(const DataTypePtr &, const DataTypeUInt16 *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeUInt32>(const DataTypePtr &, const DataTypeUInt32 *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeUInt64>(const DataTypePtr &, const DataTypeUInt64 *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeUInt128>(const DataTypePtr &, const DataTypeUInt128 *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeUInt256>(const DataTypePtr &, const DataTypeUInt256 *, bool) const;

}
