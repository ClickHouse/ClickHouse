-- Argument shapes of `range` that select its constant-start dispatch paths, and the two
-- rejections of an argument the function does not support.
-- Expected behaviour: the FunctionDocumentation of REGISTER_FUNCTION(Range) in
-- src/Functions/array/range.cpp -- the supported types are UInt8/16/32/64 and Int8/16/32/64,
-- the result is [start, end) with `step` increments, the element type is the common type of the
-- arguments, and an exception is thrown if an argument of type Nullable(T) has a NULL value.

-- A NULL held by a *constant* Nullable argument is rejected like a NULL in a full column.
SELECT range(CAST(NULL, 'Nullable(UInt32)'), materialize(4::UInt32)); -- { serverError BAD_ARGUMENTS }

-- With one argument an IP address is rejected by the type check. `start` and `end` of the other forms can be `IPv4` (02584_range_ipv4).
SELECT range(toIPv4('0.0.0.3')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT range(materialize(toIPv4('0.0.0.3'))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT range(toNullable(toIPv4('0.0.0.3'))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT range(toIPv6('::3')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT range(toIPv4('0.0.0.0'), toIPv4('0.0.0.4'), 2);

-- Constant start with the implicit constant step 1; the common type of Int8 and Int32 is signed.
SELECT range(-2, materialize(2::Int32));

-- Constant start with a non-constant step, for a signed and for an unsigned element type.
SELECT range(-1::Int32, materialize(4::Int32), materialize(2::Int32));
SELECT range(1::UInt32, materialize(4::UInt32), materialize(2::UInt32));
