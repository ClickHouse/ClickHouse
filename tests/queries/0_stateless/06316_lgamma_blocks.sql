-- `lgamma` computes a block of rows whose arguments are all in [8, 2^58) with its own formula, a block where at least a
-- third of the arguments are in that range with the formula for them and `lgamma_r` for the others, and any other block
-- with `lgamma_r` row by row. All must give the same bits. `lgamma` inside `arrayMap` runs on the array elements as one
-- column, in this order: alone, the values below form blocks in the range; each followed by three other values, every
-- block uses `lgamma_r`; each followed by one other value, every block is split.

WITH arrayConcat(
        [8., reinterpretAsFloat64(toUInt64(4868391197187506175))],
        arrayMap(n -> reinterpretAsFloat64(toUInt64(4620693217682128896 + cityHash64(n) % 247697979505377280)), range(3000))) AS large
SELECT arrayAll(x -> x >= 8 AND x < pow(2, 58), large);

WITH arrayConcat(
        [8., reinterpretAsFloat64(toUInt64(4868391197187506175))],
        arrayMap(n -> reinterpretAsFloat64(toUInt64(4620693217682128896 + cityHash64(n) % 247697979505377280)), range(3000))) AS large,
    arrayFlatten(arrayMap(x -> [x, 1.5, 1.5, 1.5], large)) AS sparse
SELECT arrayMap(x -> reinterpretAsUInt64(lgamma(x)), large)
    = arrayFilter((l, i) -> i % 4 = 1, arrayMap(x -> reinterpretAsUInt64(lgamma(x)), sparse), arrayEnumerate(sparse));

WITH arrayConcat(
        [8., reinterpretAsFloat64(toUInt64(4868391197187506175))],
        arrayMap(n -> reinterpretAsFloat64(toUInt64(4620693217682128896 + cityHash64(n) % 247697979505377280)), range(3000))) AS large,
    arrayFlatten(arrayMap(x -> [x, 1.5, 1.5, 1.5], large)) AS sparse,
    arrayFlatten(arrayMap(x -> [x, 1.5], large)) AS dense
SELECT arrayFilter((l, i) -> i % 4 = 1, arrayMap(x -> reinterpretAsUInt64(lgamma(x)), sparse), arrayEnumerate(sparse))
    = arrayFilter((l, i) -> i % 2 = 1, arrayMap(x -> reinterpretAsUInt64(lgamma(x)), dense), arrayEnumerate(dense));

WITH arrayConcat([7.999999999999999], arrayMap(n -> 7 + n / 1000, range(1000))) AS below_8,
    arrayFlatten(arrayMap(x -> [x, 1.5], below_8)) AS mixed
SELECT arrayMap(x -> reinterpretAsUInt64(lgamma(x)), below_8)
    = arrayFilter((l, i) -> i % 2 = 1, arrayMap(x -> reinterpretAsUInt64(lgamma(x)), mixed), arrayEnumerate(mixed));

WITH arrayConcat(
        arrayMap(n -> [nan, inf, -inf, 0., -0., 5e-324, 1., 2., 7.999999999999999, -0.5, -2.5, -1., -3., pow(2, 58), 1e300][n % 15 + 1], range(600)),
        arrayMap(n -> (n + 1) / 64, range(511)),
        arrayMap(n -> -(n + 0.25), range(200)),
        arrayMap(n -> -toFloat64(n + 1), range(100))) AS other,
    arrayFlatten(arrayMap(x -> [x, 100.], other)) AS mixed
SELECT arrayMap(x -> reinterpretAsUInt64(lgamma(x)), other)
    = arrayFilter((l, i) -> i % 2 = 1, arrayMap(x -> reinterpretAsUInt64(lgamma(x)), mixed), arrayEnumerate(mixed));

SELECT toTypeName(lgamma(toFloat32(1))), toTypeName(lgamma(toDecimal64(1, 2)));
