#include <Functions/FunctionsConversionWrappers.h>

namespace DB::detail
{

template FunctionCast::WrapperType FunctionCast::createDecimalWrapper<DataTypeDateTime64>(const DataTypePtr &, const DataTypeDateTime64 *, bool) const;
template FunctionCast::WrapperType FunctionCast::createDecimalWrapper<DataTypeTime64>(const DataTypePtr &, const DataTypeTime64 *, bool) const;

}
