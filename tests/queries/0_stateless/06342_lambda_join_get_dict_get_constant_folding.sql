-- A lambda over constant arguments whose body reads a `Join` table or a dictionary is folded into a constant,
-- so `transform` accepts the array it builds as its constant mapping.
CREATE TABLE j_06342 (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k);
INSERT INTO j_06342 VALUES (1, 7), (2, 9);
CREATE TABLE src_06342 (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO src_06342 VALUES (1, 10), (2, 20);
CREATE DICTIONARY d_06342 (k UInt64, v UInt64) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src_06342')) LIFETIME(0) LAYOUT(FLAT());

SELECT number, transform(number, [toUInt64(1), toUInt64(2)], arrayMap(i -> joinGet('j_06342', 'v', i), [toUInt64(1), toUInt64(2)]), toUInt64(0))
FROM numbers(3);
SELECT number, transform(number, [toUInt64(1), toUInt64(2)], arrayMap(i -> dictGet('d_06342', 'v', i), [toUInt64(1), toUInt64(2)]), toUInt64(0))
FROM numbers(3);
SELECT isConstant(arrayMap(i -> joinGet('j_06342', 'v', i), [toUInt64(1)])), isConstant(arrayMap(i -> dictHas('d_06342', i), [toUInt64(1)]));
-- A lambda that can return another value on each evaluation is not folded.
SELECT isConstant(arrayMap(i -> rand(i), [toUInt64(1)]));

-- Over a sparse column, such a lambda is executed once per distinct value, not once per row.
CREATE TABLE sparse_06342 (c UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5;
INSERT INTO sparse_06342 SELECT if(number = 0, 1, 0) FROM numbers(200000);
SELECT sum(arrayFold((acc, x) -> acc + joinGet('j_06342', 'v', x), range(toUInt64(30)), c)) FROM sparse_06342
SETTINGS max_threads = 1, max_block_size = 65409, max_memory_usage = 10000000;
DROP TABLE sparse_06342;

DROP DICTIONARY d_06342;
DROP TABLE src_06342;
DROP TABLE j_06342;
