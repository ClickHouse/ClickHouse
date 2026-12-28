#include <Functions/FunctionsConversionCastWrappers.h>

namespace DB
{

namespace detail
{

#define INSTANTIATE_WRAPPER(ToDataType) \
    template FunctionCast::WrapperType FunctionCast::createWrapper<ToDataType>(const DataTypePtr &, const ToDataType *, bool) const;

INSTANTIATE_WRAPPER(DataTypeDate)
INSTANTIATE_WRAPPER(DataTypeDate32)
INSTANTIATE_WRAPPER(DataTypeDateTime)
INSTANTIATE_WRAPPER(DataTypeTime)

#undef INSTANTIATE_WRAPPER

#define INSTANTIATE_DECIMAL_WRAPPER(ToDataType) \
    template FunctionCast::WrapperType FunctionCast::createDecimalWrapper<ToDataType>(const DataTypePtr &, const ToDataType *, bool) const;

INSTANTIATE_DECIMAL_WRAPPER(DataTypeDateTime64)
INSTANTIATE_DECIMAL_WRAPPER(DataTypeTime64)

#undef INSTANTIATE_DECIMAL_WRAPPER

}

}
