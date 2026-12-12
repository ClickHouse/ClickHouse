-- `CREATE TABLE ... AS` with its own settings inherits the effective value of a setting the source repeats around its alias.

DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS dst;

CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, allow_experimental_block_number_column = 0, enable_block_number_column = 1;
CREATE TABLE dst AS src SETTINGS index_granularity = 8192;

INSERT INTO src VALUES (1);
INSERT INTO src VALUES (2);
INSERT INTO dst VALUES (1);
INSERT INTO dst VALUES (2);
OPTIMIZE TABLE src FINAL;
OPTIMIZE TABLE dst FINAL;
SELECT table, count() FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('src', 'dst') AND column = '_block_number' AND active
GROUP BY table ORDER BY table;

DROP TABLE src;
DROP TABLE dst;

-- An explicit setting of the new table wins over an inherited one also when it is spelled as an alias.
CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 0, enable_block_number_column = 1;
CREATE TABLE dst AS src SETTINGS allow_experimental_block_number_column = 0;
INSERT INTO dst VALUES (1);
INSERT INTO dst VALUES (2);
OPTIMIZE TABLE dst FINAL;
SELECT count() FROM system.parts_columns
WHERE database = currentDatabase() AND table = 'dst' AND column = '_block_number' AND active;

DROP TABLE src;
DROP TABLE dst;
-- Temporary line to make the flaky check run this test.
