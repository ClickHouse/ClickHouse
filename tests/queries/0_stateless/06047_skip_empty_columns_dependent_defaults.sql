-- A part written with `skip_empty_columns_on_insert` does not store a column that has only default values and records
-- it in `missing_columns`. The default expression of another column that reads such a column is evaluated over the
-- recorded values, whether the query reads the omitted column or not.

SET mutations_sync = 2, alter_sync = 2;

DROP TABLE IF EXISTS t_omitted_dep;

SELECT '-- Wide';

CREATE TABLE t_omitted_dep (x UInt8, y UInt32) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';

INSERT INTO t_omitted_dep VALUES (1, 0);
SELECT countIf(column = 'y') FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_omitted_dep' AND active;
ALTER TABLE t_omitted_dep ADD COLUMN z UInt32 DEFAULT y + 1, ADD COLUMN m UInt32 MATERIALIZED y + 100;
ALTER TABLE t_omitted_dep MODIFY COLUMN y DEFAULT 6;
INSERT INTO t_omitted_dep (x) VALUES (2);

SELECT x, y, z FROM t_omitted_dep ORDER BY x;
SELECT x, z FROM t_omitted_dep ORDER BY x;
SELECT x, m FROM t_omitted_dep ORDER BY x;
SELECT 'PREWHERE', x FROM t_omitted_dep PREWHERE z = 1;
SELECT 'WHERE', x FROM t_omitted_dep WHERE z = 7 SETTINGS optimize_move_to_prewhere = 0;

DROP TABLE t_omitted_dep;

SELECT '-- Compact, the default is changed without freezing';

CREATE TABLE t_omitted_dep (x UInt8, y UInt32) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000,
    skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';

INSERT INTO t_omitted_dep VALUES (1, 0);
SELECT countIf(column = 'y') FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_omitted_dep' AND active;
ALTER TABLE t_omitted_dep MODIFY COLUMN y DEFAULT 6 SETTINGS freeze_column_defaults_on_alter = 0;
ALTER TABLE t_omitted_dep ADD COLUMN z UInt32 DEFAULT y * 10 + 1;
INSERT INTO t_omitted_dep (x) VALUES (2);

SELECT x, z FROM t_omitted_dep ORDER BY x;
SELECT x, y, z FROM t_omitted_dep ORDER BY x;
OPTIMIZE TABLE t_omitted_dep FINAL;
SELECT x, z FROM t_omitted_dep ORDER BY x;

DROP TABLE t_omitted_dep;

SELECT '-- An array of a Nested data structure in a Wide part';

-- The reader of a `Wide` part does not take the record of an array of a `Nested` data structure with shared offsets:
-- the array is calculated from its current default, so the columns that the default reads are read as well.
CREATE TABLE t_omitted_dep (x UInt8, y String, `n.a` Array(String)) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';

INSERT INTO t_omitted_dep VALUES (1, 'Hello', []);
SELECT countIf(column = 'n.a') FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_omitted_dep' AND active;
ALTER TABLE t_omitted_dep MODIFY COLUMN `n.a` Array(String) DEFAULT [y];
ALTER TABLE t_omitted_dep ADD COLUMN d UInt64 DEFAULT length(`n.a`[1]);

SELECT (SELECT groupArray(`n.a`) FROM t_omitted_dep) = (SELECT groupArray(t.1) FROM (SELECT (`n.a`, y) AS t FROM t_omitted_dep));
SELECT (SELECT groupArray(d) FROM t_omitted_dep) = (SELECT groupArray(t.1) FROM (SELECT (d, y) AS t FROM t_omitted_dep));
SELECT (SELECT groupArray(d) FROM t_omitted_dep) = (SELECT groupArray(t.1) FROM (SELECT (d, `n.a`) AS t FROM t_omitted_dep));

DROP TABLE t_omitted_dep;
