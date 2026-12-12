-- `CREATE TABLE ... AS` copies a `Nested` column as it is in the source, also with `flatten_nested = 1`.

SET flatten_nested = 0, enable_subcolumn_codecs = 1;
CREATE TABLE src (n Nested(x UInt64), CODEC n.size0 (LZ4)) ENGINE = MergeTree ORDER BY tuple();

SET flatten_nested = 1;
CREATE TABLE dst AS src;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'dst';

DROP TABLE dst;
DROP TABLE src;
