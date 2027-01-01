-- The step of a descending `WITH FILL` is negative: it must not be converted to the unsigned type of the key.

SELECT 'UInt128';
SELECT groupArray(x) FROM (SELECT toUInt128(2) AS x ORDER BY x DESC WITH FILL STALENESS -3);
-- The fill stops at zero instead of wrapping around.
SELECT groupArray(x) FROM (SELECT toUInt128(2) AS x ORDER BY x DESC WITH FILL STALENESS -10);
SELECT groupArray(x) FROM (SELECT toUInt128(7) AS x ORDER BY x DESC WITH FILL FROM 9 TO 0 STEP -2);
SELECT groupArray(x) FROM (SELECT arrayJoin([toUInt128(6), toUInt128(3)]) AS x ORDER BY x DESC WITH FILL);
SELECT groupArray(x) FROM (SELECT toUInt128('18446744073709551617') AS x ORDER BY x DESC WITH FILL STALENESS -3);

SELECT 'UInt256';
SELECT groupArray(x) FROM (SELECT toUInt256(2) AS x ORDER BY x DESC WITH FILL STALENESS -3);
-- The fill stops at zero instead of wrapping around.
SELECT groupArray(x) FROM (SELECT toUInt256(2) AS x ORDER BY x DESC WITH FILL STALENESS -10);
SELECT groupArray(x) FROM (SELECT toUInt256(7) AS x ORDER BY x DESC WITH FILL FROM 9 TO 0 STEP -2);
SELECT groupArray(x) FROM (SELECT arrayJoin([toUInt256(6), toUInt256(3)]) AS x ORDER BY x DESC WITH FILL);
SELECT groupArray(x) FROM (SELECT toUInt256('18446744073709551617') AS x ORDER BY x DESC WITH FILL STALENESS -3);

SELECT 'UInt512';
SELECT groupArray(x) FROM (SELECT toUInt512(2) AS x ORDER BY x DESC WITH FILL STALENESS -3);
-- The fill stops at zero instead of wrapping around.
SELECT groupArray(x) FROM (SELECT toUInt512(2) AS x ORDER BY x DESC WITH FILL STALENESS -10);
SELECT groupArray(x) FROM (SELECT toUInt512(7) AS x ORDER BY x DESC WITH FILL FROM 9 TO 0 STEP -2);
SELECT groupArray(x) FROM (SELECT arrayJoin([toUInt512(6), toUInt512(3)]) AS x ORDER BY x DESC WITH FILL);
SELECT groupArray(x) FROM (SELECT toUInt512('18446744073709551617') AS x ORDER BY x DESC WITH FILL STALENESS -3);

-- A positive step that does not fit the signed type of the same width is still accepted.
SELECT groupArray(x) FROM (SELECT toUInt128(1) AS x ORDER BY x WITH FILL TO toUInt128('340282366920938463463374607431768211455') STEP toUInt128('170141183460469231731687303715884105730'));

SELECT groupArray(x) FROM (SELECT toUInt128(2) AS x ORDER BY x DESC WITH FILL STALENESS -3) SETTINGS enable_analyzer = 0;
