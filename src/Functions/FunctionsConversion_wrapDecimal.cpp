#include <Functions/FunctionsConversionWrappers.h>

namespace DB::detail
{

template FunctionCast::WrapperType FunctionCast::createDecimalWrapper<DataTypeDecimal<Decimal32>>(const DataTypePtr &, const DataTypeDecimal<Decimal32> *, bool) const;
template FunctionCast::WrapperType FunctionCast::createDecimalWrapper<DataTypeDecimal<Decimal64>>(const DataTypePtr &, const DataTypeDecimal<Decimal64> *, bool) const;
template FunctionCast::WrapperType FunctionCast::createDecimalWrapper<DataTypeDecimal<Decimal128>>(const DataTypePtr &, const DataTypeDecimal<Decimal128> *, bool) const;
template FunctionCast::WrapperType FunctionCast::createDecimalWrapper<DataTypeDecimal<Decimal256>>(const DataTypePtr &, const DataTypeDecimal<Decimal256> *, bool) const;

}
