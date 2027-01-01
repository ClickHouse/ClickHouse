#include <Functions/FunctionsConversionCastWrappers.h>

namespace DB
{

namespace detail
{

#define INSTANTIATE_WRAPPER(ToDataType) \
    template FunctionCast::WrapperType FunctionCast::createWrapper<ToDataType>(const DataTypePtr &, const ToDataType *, bool) const;

INSTANTIATE_WRAPPER(DataTypeUInt8)
INSTANTIATE_WRAPPER(DataTypeUInt16)
INSTANTIATE_WRAPPER(DataTypeUInt32)
INSTANTIATE_WRAPPER(DataTypeUInt64)
INSTANTIATE_WRAPPER(DataTypeUInt128)
INSTANTIATE_WRAPPER(DataTypeUInt256)
INSTANTIATE_WRAPPER(DataTypeUInt512)
INSTANTIATE_WRAPPER(DataTypeInt8)
INSTANTIATE_WRAPPER(DataTypeInt16)
INSTANTIATE_WRAPPER(DataTypeInt32)
INSTANTIATE_WRAPPER(DataTypeInt64)
INSTANTIATE_WRAPPER(DataTypeInt128)
INSTANTIATE_WRAPPER(DataTypeInt256)
INSTANTIATE_WRAPPER(DataTypeInt512)
INSTANTIATE_WRAPPER(DataTypeBFloat16)
INSTANTIATE_WRAPPER(DataTypeFloat32)
INSTANTIATE_WRAPPER(DataTypeFloat64)
INSTANTIATE_WRAPPER(DataTypeUUID)
INSTANTIATE_WRAPPER(DataTypeIPv4)
INSTANTIATE_WRAPPER(DataTypeIPv6)

#undef INSTANTIATE_WRAPPER

#define INSTANTIATE_DECIMAL_WRAPPER(ToDataType) \
    template FunctionCast::WrapperType FunctionCast::createDecimalWrapper<ToDataType>(const DataTypePtr &, const ToDataType *, bool) const;

INSTANTIATE_DECIMAL_WRAPPER(DataTypeDecimal<Decimal32>)
INSTANTIATE_DECIMAL_WRAPPER(DataTypeDecimal<Decimal64>)
INSTANTIATE_DECIMAL_WRAPPER(DataTypeDecimal<Decimal128>)
INSTANTIATE_DECIMAL_WRAPPER(DataTypeDecimal<Decimal256>)
INSTANTIATE_DECIMAL_WRAPPER(DataTypeDecimal<Decimal512>)

#undef INSTANTIATE_DECIMAL_WRAPPER

}

}
