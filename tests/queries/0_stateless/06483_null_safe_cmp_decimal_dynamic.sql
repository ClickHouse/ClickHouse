-- Null-safe comparison of a `Decimal`, `DateTime64` or `Time64` with a `Dynamic` must not throw,
-- the result is the same as for two `Dynamic` values.

SELECT toDateTime64(1, 3) <=> toDateTime64(1, 3)::Dynamic;
SELECT toDateTime64(1, 3)::Dynamic <=> toDateTime64(1, 3);
SELECT toDateTime64(1, 3) IS DISTINCT FROM toDateTime64(1, 3)::Dynamic;
SELECT toDateTime64(1, 3) <=> toDateTime64(2, 3)::Dynamic;

SELECT toDecimal32(1, 1) <=> toDecimal32(1, 1)::Dynamic;
SELECT toDecimal32(1, 1)::Dynamic <=> toDecimal32(1, 1);
SELECT toDecimal32(1, 1) IS DISTINCT FROM toDecimal32(1, 1)::Dynamic;
SELECT toDecimal128(1, 5) <=> toDecimal128(1, 5)::Dynamic;
SELECT toDecimal32(1, 1) <=> toDecimal32(2, 1)::Dynamic;
SELECT toDecimal32(1, 1) <=> 'a'::Dynamic;
SELECT toDecimal32(1, 1) <=> NULL::Dynamic;
SELECT toDecimal32(1, 1) IS DISTINCT FROM NULL::Dynamic;

SELECT toTime64(1, 3) <=> toTime64(1, 3)::Dynamic;
SELECT tuple(toDecimal32(1, 1)) <=> tuple(toDecimal32(1, 1)::Dynamic);
SELECT tuple(toDecimal32(1, 1)) <=> tuple(toDecimal32(2, 1)::Dynamic);

SELECT d, d <=> toDecimal32(1, 1), d IS DISTINCT FROM toDecimal32(1, 1)
FROM (SELECT arrayJoin([toDecimal32(1, 1)::Dynamic, toDecimal32(2, 1)::Dynamic, 'a'::Dynamic, NULL::Dynamic]) AS d);
