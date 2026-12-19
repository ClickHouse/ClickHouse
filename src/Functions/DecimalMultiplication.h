#pragma once

#include <Columns/IColumn_fwd.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/Context_fwd.h>


namespace DB
{

struct ColumnWithTypeAndName;

/** The type of the product of two decimals.
  *
  * The scale of the product is the sum of the scales of the arguments, and the product of numbers of `P1` and `P2`
  * digits has up to `P1 + P2` digits. So `Decimal(P1, S1) * Decimal(P2, S2)` is `Decimal(P1 + P2, S1 + S2)`:
  * every product fits there, and the result is exact. The precision is limited by the maximum for `Decimal`,
  * so only a product with a `Decimal512` can overflow.
  *
  * If not `extend_precision`, it is what it was before this rule: the widest of the types of the arguments
  * with its maximum precision and the same scale. A product often does not fit there
  * (`Decimal(18, 9) * Decimal(18, 9)` is `Decimal(18, 18)`, which holds only numbers below ten).
  */
DataTypePtr getDecimalMultiplicationResultType(const IDataType & left, const IDataType & right, bool extend_precision);

/// The value of the setting `decimal_multiplication_extends_precision`. It is enabled if there is no context.
bool decimalMultiplicationExtendsPrecision(const ContextPtr & context);

/// What is considered an overflow of the multiplication of decimals.
enum class DecimalMultiplicationOverflow : uint8_t
{
    /// Nothing: a product that does not fit is cut to the width of the type of the result.
    Ignore,
    /// The result does not fit into the integer that stores the values of the type, as for the other operations on decimals.
    Value,
    /// The result has more digits than the precision of the type. It is what `multiplyDecimal` does.
    Precision,
};

/** The product of two decimals, as a value of `result_type`: a column, or a constant if both arguments are constants.
  *
  * The product is calculated exactly, whatever the types are. If the scale of `result_type` is not the sum of the scales
  * of the arguments, the product is brought to it: the excessive digits of the fraction are discarded (not rounded).
  * Throws `DECIMAL_OVERFLOW` on an overflow, see `DecimalMultiplicationOverflow`.
  *
  * It is the implementation of both the multiplication operator and `multiplyDecimal`.
  */
ColumnPtr multiplyDecimals(
    const ColumnWithTypeAndName & left, const ColumnWithTypeAndName & right, const DataTypePtr & result_type,
    DecimalMultiplicationOverflow overflow);

}
