-- The Hamming distance of two FixedString(N) is up to 8 * N bits, so the result type is UInt32 for every N.
SELECT 'n8191', bitHammingDistance(toFixedString(repeat('\xFF', 8191), 8191), toFixedString('', 8191)) AS d, toTypeName(d);
SELECT 'n16', toTypeName(bitHammingDistance(toFixedString('a', 16), toFixedString('b', 16)));
SELECT 'const-const', bitHammingDistance(toFixedString(repeat('\xFF', 8192), 8192), toFixedString('', 8192)) AS d, toTypeName(d);
SELECT 'vector-const', bitHammingDistance(materialize(toFixedString(repeat('\xFF', 8192), 8192)), toFixedString('', 8192)) AS d, toTypeName(d);
SELECT 'const-vector', bitHammingDistance(toFixedString(repeat('\xFF', 8192), 8192), materialize(toFixedString('', 8192))) AS d, toTypeName(d);
SELECT 'vector-vector', bitHammingDistance(materialize(toFixedString(repeat('\xFF', 8192), 8192)), materialize(toFixedString('', 8192))) AS d, toTypeName(d);
SELECT 'rows', number, bitHammingDistance(toFixedString(repeat('\xFF', 8192 - number * 1000), 8192), toFixedString('', 8192)) FROM numbers(3) ORDER BY number;
SELECT 'n100000', bitHammingDistance(toFixedString(repeat('\xFF', 100000), 100000), toFixedString('', 100000)) AS d, toTypeName(d);
SELECT 'nullable', bitHammingDistance(toNullable(toFixedString(repeat('\xFF', 8192), 8192)), toFixedString('', 8192)) AS d, toTypeName(d);
SELECT 'lowcardinality', bitHammingDistance(toLowCardinality(toFixedString(repeat('\xFF', 8192), 8192)), toFixedString('', 8192)) AS d, toTypeName(d);
