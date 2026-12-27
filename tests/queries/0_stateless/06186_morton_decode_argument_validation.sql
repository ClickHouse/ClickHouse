-- Argument validation of `mortonDecode`, i.e. the first-argument checks of
-- FunctionSpaceFillingCurveDecode::getReturnTypeImpl in src/Functions/FunctionSpaceFillingCurve.h.
-- Expected behaviour: the FunctionDocumentation block of `mortonDecode` in
-- src/Functions/mortonDecode.cpp. The first argument is a constant and is either the
-- resulting tuple size ("Integer value no more than 8") in simple mode, or a range mask
-- ("Tuple(UInt8/16/32/64)") in expanded mode, whose elements are shrink ratios from
-- `1` ("no shrink") to `8` ("up to 8x shrink").
-- Only the error code names and the decoded tuple are asserted, never a message text.

-- The first argument must be a constant: `mortonDecode` names it in
-- getArgumentsThatAreAlwaysConstant(), so a materialized column is refused.
SELECT mortonDecode(materialize(2), 1); -- { serverError ILLEGAL_COLUMN }

-- A constant that is neither a Tuple (expanded mode) nor a native UInt (simple mode)
-- fits neither documented mode.
SELECT mortonDecode('x', 1); -- { serverError ILLEGAL_COLUMN }

-- Simple mode: the resulting tuple size is at least 1, so a zero-sized result is refused.
-- The other end of the documented 1-8 range is already covered by
-- 02457_morton_coding_with_mask.sql.
SELECT mortonDecode(0, 1); -- { serverError ARGUMENT_OUT_OF_BOUND }

-- Expanded mode: every element of the range mask is an unsigned integer.
SELECT mortonDecode((1, 'a'), 1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- Expanded mode: a shrink ratio above the documented maximum of 8 ...
SELECT mortonDecode(tuple(9), 1); -- { serverError ARGUMENT_OUT_OF_BOUND }
-- ... and one below the documented minimum of 1.
SELECT mortonDecode(tuple(0), 1); -- { serverError ARGUMENT_OUT_OF_BOUND }

-- A valid asymmetric range mask still decodes: `mortonDecode` inverts `mortonEncode`
-- while every argument stays inside the domain its own ratio leaves it.
-- (2, 6) shrinks the first argument 2x and the second 6x, so 123 (7 bits) and 15 (4 bits)
-- occupy 14 and 24 of the 32 bits per dimension that a 2-dimensional code holds.
SELECT mortonDecode((2, 6), mortonEncode((2, 6), 123, 15));
