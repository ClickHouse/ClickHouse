#include <Functions/FunctionsConversionWrappers.h>

namespace DB::detail
{

template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeDate>(const DataTypePtr &, const DataTypeDate *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeDate32>(const DataTypePtr &, const DataTypeDate32 *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeDateTime>(const DataTypePtr &, const DataTypeDateTime *, bool) const;
template FunctionCast::WrapperType FunctionCast::createWrapper<DataTypeTime>(const DataTypePtr &, const DataTypeTime *, bool) const;

}
