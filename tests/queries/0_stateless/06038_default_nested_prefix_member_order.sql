-- A DEFAULT or MATERIALIZED expression that names a flattened Nested by its prefix sees the members in the order of the table.

DROP TABLE IF EXISTS t_default_nested_prefix;

CREATE TABLE t_default_nested_prefix
(
    n Nested(a UInt64, b String),
    c String DEFAULT toString(n),
    m String MATERIALIZED toString(n),
    e UInt64 DEFAULT n[1].1
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t_default_nested_prefix (n.a, n.b) VALUES ([3, 4], ['x', 'y']);
INSERT INTO t_default_nested_prefix (n.b, n.a) VALUES (['z'], [5]);
SELECT n.a, c, m, e FROM t_default_nested_prefix ORDER BY n.a;

DROP TABLE t_default_nested_prefix;

CREATE TABLE t_default_nested_prefix (n Nested(x UInt64, y String, z Float64), c String DEFAULT toString(n)) ENGINE = Memory;
INSERT INTO t_default_nested_prefix (n.x, n.y, n.z) VALUES ([3], ['a'], [1.5]);
SELECT c FROM t_default_nested_prefix;
DROP TABLE t_default_nested_prefix;

CREATE TABLE t_default_nested_prefix (n Nested(b String, a UInt64), c String DEFAULT toString(n)) ENGINE = Memory;
INSERT INTO t_default_nested_prefix (n.b, n.a) VALUES (['x'], [3]);
SELECT c FROM t_default_nested_prefix;
DROP TABLE t_default_nested_prefix;

-- A part written before the column was added.
CREATE TABLE t_default_nested_prefix (n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_default_nested_prefix VALUES ([3, 4], ['x', 'y']);
ALTER TABLE t_default_nested_prefix ADD COLUMN c String DEFAULT toString(n);
SELECT c, n.a, n.b FROM t_default_nested_prefix;
DROP TABLE t_default_nested_prefix;

-- A file that lacks the column, read with the members in both orders.
INSERT INTO FUNCTION file(currentDatabase() || '_06038.jsonl', JSONEachRow, '`n.a` Array(UInt64), `n.b` Array(String)') SETTINGS engine_file_truncate_on_insert = 1 VALUES ([3, 4], ['x', 'y']);
SELECT c, n.a, n.b FROM file(currentDatabase() || '_06038.jsonl', JSONEachRow, '`n.a` Array(UInt64), `n.b` Array(String), c String DEFAULT toString(n)');
SELECT c, n.b, n.a FROM file(currentDatabase() || '_06038.jsonl', JSONEachRow, '`n.a` Array(UInt64), `n.b` Array(String), c String DEFAULT toString(n)');

-- A part converted on the fly by a pending ALTER, read with the members in both orders.
CREATE TABLE t_default_nested_prefix (n Nested(a UInt8, b FixedString(1)), c Nullable(UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_default_nested_prefix VALUES ([3, 4], ['x', 'y'], NULL);
SYSTEM STOP MERGES t_default_nested_prefix;
ALTER TABLE t_default_nested_prefix MODIFY COLUMN n.a Array(UInt64), MODIFY COLUMN n.b Array(String), MODIFY COLUMN c UInt64 DEFAULT n[1].1 + 1 SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT n.a, n.b, c FROM t_default_nested_prefix;
SELECT n.b, n.a, c FROM t_default_nested_prefix;
SYSTEM START MERGES t_default_nested_prefix;
DROP TABLE t_default_nested_prefix;

-- A Parquet file that lacks the column, read with a PREWHERE on either member.
INSERT INTO FUNCTION file(currentDatabase() || '_06038.parquet', Parquet, '`n.a` Array(UInt64), `n.b` Array(String)') SETTINGS engine_file_truncate_on_insert = 1 VALUES ([3, 4], ['x', 'y']);
SELECT c, n.a, n.b FROM file(currentDatabase() || '_06038.parquet', Parquet, '`n.a` Array(UInt64), `n.b` Array(String), c String DEFAULT toString(n)') PREWHERE n.b[1] = 'x';
SELECT c, n.a, n.b FROM file(currentDatabase() || '_06038.parquet', Parquet, '`n.a` Array(UInt64), `n.b` Array(String), c String DEFAULT toString(n)') PREWHERE n.a[1] = 3;
