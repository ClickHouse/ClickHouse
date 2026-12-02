#include <Functions/FunctionsConversionWrappers.h>

namespace DB::detail
{

template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeInt8>(const DataTypePtr &, const DataTypeInt8 *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeInt16>(const DataTypePtr &, const DataTypeInt16 *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeInt32>(const DataTypePtr &, const DataTypeInt32 *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeInt64>(const DataTypePtr &, const DataTypeInt64 *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeInt128>(const DataTypePtr &, const DataTypeInt128 *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeInt256>(const DataTypePtr &, const DataTypeInt256 *, bool) const;

}
