-- https://github.com/ClickHouse/ClickHouse/issues/138234
-- The distance of a narrower first argument and a wider second one does not wrap around.

WITH toUInt128(0) AS a, bitNot(toUInt256(0)) AS b SELECT bitHammingDistance(a, b), bitHammingDistance(b, a), bitCount(bitXor(a, b));
WITH toUInt128(0) AS a, bitNot(toUInt512(0)) AS b SELECT bitHammingDistance(a, b), bitHammingDistance(b, a), bitCount(bitXor(a, b));
WITH bitNot(toUInt128(0)) AS a, bitNot(toUInt512(0)) AS b SELECT bitHammingDistance(a, b), bitHammingDistance(b, a), bitCount(bitXor(a, b));
WITH toInt128(0) AS a, toInt256(-1) AS b SELECT bitHammingDistance(a, b), bitHammingDistance(b, a), bitCount(bitXor(a, b));
WITH toInt128(0) AS a, toInt512(-1) AS b SELECT bitHammingDistance(a, b), bitHammingDistance(b, a), bitCount(bitXor(a, b));

-- Columns: vector-vector, vector-constant and constant-vector.
WITH toUInt128(0) AS a, bitNot(toUInt256(0)) AS b
SELECT bitHammingDistance(materialize(a), materialize(b)), bitHammingDistance(materialize(a), b), bitHammingDistance(a, materialize(b));
SELECT bitHammingDistance(toUInt128(number), bitNot(toUInt512(0))) FROM numbers(4);

SELECT
    toTypeName(bitHammingDistance(toUInt128(0), toUInt256(0))),
    toTypeName(bitHammingDistance(toUInt256(0), toUInt128(0))),
    toTypeName(bitHammingDistance(toInt128(0), toUInt512(0))),
    toTypeName(bitHammingDistance(toUInt512(0), toInt128(0))),
    toTypeName(bitHammingDistance(toUInt128(0), toUInt128(0)));
