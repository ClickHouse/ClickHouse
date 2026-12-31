-- A table created without a column list has the same columns before and after it is loaded again:
-- the names, types and defaults of the source, without its codecs and comments.

CREATE TABLE src (id UInt32, dt Date, s String CODEC(ZSTD(5)) COMMENT 'payload') ENGINE = MergeTree ORDER BY id;
CREATE TABLE m ENGINE = Merge(currentDatabase(), '^src$');
CREATE TABLE d ENGINE = Distributed('test_shard_localhost', currentDatabase(), 'src');
CREATE TABLE b ENGINE = Buffer(currentDatabase(), src, 1, 10, 100, 10000, 1000000, 10000000, 100000000);
CREATE TABLE r ENGINE = Remote('127.0.0.1', currentDatabase(), src);

SELECT 'before', table, name, compression_codec, comment FROM system.columns
WHERE database = currentDatabase() AND table IN ('src', 'm', 'd', 'b', 'r') AND name = 's' ORDER BY table;
-- `CODEC(`: CI may randomize a table setting such as `marks_compression_codec = 'ZSTD'` into the copy.
CREATE TABLE copy_before AS m ENGINE = MergeTree ORDER BY id;
SELECT 'copy before', create_table_query LIKE '%CODEC(ZSTD%' FROM system.tables WHERE database = currentDatabase() AND name = 'copy_before';

DETACH TABLE m;
ATTACH TABLE m;
DETACH TABLE d;
ATTACH TABLE d;
DETACH TABLE b;
ATTACH TABLE b;
DETACH TABLE r;
ATTACH TABLE r;

SELECT 'after', table, name, compression_codec, comment FROM system.columns
WHERE database = currentDatabase() AND table IN ('src', 'm', 'd', 'b', 'r') AND name = 's' ORDER BY table;
CREATE TABLE copy_after AS m ENGINE = MergeTree ORDER BY id;
SELECT 'copy after', create_table_query LIKE '%CODEC(ZSTD%' FROM system.tables WHERE database = currentDatabase() AND name = 'copy_after';
