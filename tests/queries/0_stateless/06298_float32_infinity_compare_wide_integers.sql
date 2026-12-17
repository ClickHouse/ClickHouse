-- Float32 and BFloat16 infinities are compared with 256-bit integers as infinities, not as 2^128.
SELECT
    CAST(inf, 'Float32') > toInt256('1' || repeat('0', 70)),
    CAST(-inf, 'Float32') < toInt256('-1' || repeat('0', 70)),
    CAST(inf, 'Float32') > toUInt256('1' || repeat('0', 70)),
    CAST(inf, 'Float32') = toInt256('340282366920938463463374607431768211456'),
    CAST(-inf, 'Float32') = toInt256('-340282366920938463463374607431768211456'),
    CAST(-inf, 'Float32') < toInt256('-57896044618658097711785492504343953926634992332820282019728792003956564819968'),
    toInt256('1' || repeat('0', 70)) < CAST(inf, 'Float32'),
    CAST(inf, 'BFloat16') > toInt256('1' || repeat('0', 70)),
    CAST(inf, 'BFloat16') = toUInt256('340282366920938463463374607431768211456');

-- NaN and finite values are unchanged.
SELECT
    CAST(nan, 'Float32') > toInt256(1), CAST(nan, 'Float32') < toInt256(1), CAST(nan, 'Float32') = toInt256(1),
    CAST(3.4028235e38, 'Float32') < toInt256('340282366920938463463374607431768211456'),
    CAST(3.4028235e38, 'Float32') = toInt256('340282346638528859811704183484516925440'),
    CAST(3.4028235e38, 'Float32') > toInt256('340282346638528859811704183484516925439');

DROP TABLE IF EXISTS t_float_inf;
CREATE TABLE t_float_inf (f32 Float32, bf16 BFloat16) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_float_inf VALUES (inf, inf), (1, 1), (-inf, -inf), (nan, nan);
SELECT countIf(f32 > toInt256('1' || repeat('0', 70))), countIf(f32 < toInt256('-1' || repeat('0', 70))),
       countIf(f32 = toInt256('340282366920938463463374607431768211456')),
       countIf(bf16 > toUInt256('1' || repeat('0', 70))), countIf(bf16 = toUInt256('340282366920938463463374607431768211456'))
FROM t_float_inf;
DROP TABLE t_float_inf;
