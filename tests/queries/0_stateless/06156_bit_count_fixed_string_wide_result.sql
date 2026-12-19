-- The bit count of a FixedString(N) is up to 8 * N, so the result is UInt32 for every N.
SELECT 'n8191', bitCount(toFixedString(repeat('\xFF', 8191), 8191)) AS c, toTypeName(c);
SELECT 'n16', toTypeName(bitCount(toFixedString('a', 16)));
SELECT 'const', bitCount(toFixedString(repeat('\xFF', 8192), 8192)) AS c, toTypeName(c);
SELECT 'vector', bitCount(materialize(toFixedString(repeat('\xFF', 8192), 8192))) AS c, toTypeName(c);
SELECT 'rows', number, bitCount(toFixedString(repeat('\xFF', 8192 - number * 1000), 8192)) FROM numbers(3) ORDER BY number;
SELECT 'n100000', bitCount(toFixedString(repeat('\xFF', 100000), 100000)) AS c, toTypeName(c);
SELECT 'nmax', bitCount(toFixedString(repeat(repeat('\xFF', 4095), 4097), 16777215)) AS c, toTypeName(c);
SELECT 'nullable', bitCount(toNullable(toFixedString(repeat('\xFF', 8192), 8192))) AS c, toTypeName(c);
SELECT 'lowcardinality', bitCount(toLowCardinality(toFixedString(repeat('\xFF', 8192), 8192))) AS c, toTypeName(c);
