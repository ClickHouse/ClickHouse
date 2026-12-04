-- Changing the default expression of a column does not change the values of the rows written before the `ALTER`:
-- the previous default is frozen in the data parts that do not store the column.
-- https://github.com/ClickHouse/ClickHouse/issues/92475

SET mutations_sync = 2;

DROP TABLE IF EXISTS t_frozen_wide;
DROP TABLE IF EXISTS t_frozen_compact;
DROP TABLE IF EXISTS t_frozen;

SELECT '-- The example from the issue, a part in the Wide format';

CREATE TABLE t_frozen_wide (x UInt8, v UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_wide VALUES (1, 10);
ALTER TABLE t_frozen_wide ADD COLUMN y String DEFAULT 'Hello';
SELECT * FROM t_frozen_wide ORDER BY x;

ALTER TABLE t_frozen_wide MODIFY COLUMN y DEFAULT 'World';
INSERT INTO t_frozen_wide (x, v) VALUES (2, 20);
SELECT * FROM t_frozen_wide ORDER BY x;

SELECT 'parts that store y', count() FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_frozen_wide' AND active AND column = 'y';

SELECT 'mutation', command FROM system.mutations
WHERE database = currentDatabase() AND table = 't_frozen_wide' ORDER BY mutation_id;

SELECT '-- The frozen default is read with filters, in PREWHERE and in aggregation';
SELECT x FROM t_frozen_wide WHERE y = 'Hello' ORDER BY x;
SELECT x FROM t_frozen_wide PREWHERE y = 'World' ORDER BY x;
SELECT y, count() FROM t_frozen_wide GROUP BY y ORDER BY y;

SELECT '-- It is stored in the part';
ALTER TABLE t_frozen_wide DETACH PARTITION tuple();
ALTER TABLE t_frozen_wide ATTACH PARTITION tuple();
SELECT * FROM t_frozen_wide ORDER BY x;

SELECT '-- The first frozen default wins';
ALTER TABLE t_frozen_wide MODIFY COLUMN y DEFAULT 'Again';
INSERT INTO t_frozen_wide (x, v) VALUES (3, 30);
SELECT * FROM t_frozen_wide ORDER BY x;

SELECT '-- An unrelated mutation keeps it';
ALTER TABLE t_frozen_wide UPDATE v = v + 1 WHERE 1;
SELECT * FROM t_frozen_wide ORDER BY x;

SELECT '-- A merge writes the frozen values';
OPTIMIZE TABLE t_frozen_wide FINAL;
SELECT * FROM t_frozen_wide ORDER BY x;
SELECT 'parts', countIf(column = 'x'), 'parts that store y', countIf(column = 'y') FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_frozen_wide' AND active AND column IN ('x', 'y');

ALTER TABLE t_frozen_wide MODIFY COLUMN y DEFAULT 'After merge';
SELECT * FROM t_frozen_wide ORDER BY x;

DROP TABLE t_frozen_wide;

SELECT '-- The example from the issue, a part in the Compact format';

CREATE TABLE t_frozen_compact (x UInt8, v UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000000;

INSERT INTO t_frozen_compact VALUES (1, 10);
ALTER TABLE t_frozen_compact ADD COLUMN y String DEFAULT 'Hello';
ALTER TABLE t_frozen_compact MODIFY COLUMN y DEFAULT 'World';
INSERT INTO t_frozen_compact (x, v) VALUES (2, 20);
SELECT * FROM t_frozen_compact ORDER BY x;

SELECT 'parts that store y', count() FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_frozen_compact' AND active AND column = 'y';

ALTER TABLE t_frozen_compact DETACH PARTITION tuple();
ALTER TABLE t_frozen_compact ATTACH PARTITION tuple();
ALTER TABLE t_frozen_compact UPDATE v = v + 1 WHERE 1;
SELECT * FROM t_frozen_compact ORDER BY x;

OPTIMIZE TABLE t_frozen_compact FINAL;
ALTER TABLE t_frozen_compact MODIFY COLUMN y DEFAULT 'After merge';
SELECT * FROM t_frozen_compact ORDER BY x;

DROP TABLE t_frozen_compact;

SELECT '-- A column without a default expression: the default of the type is frozen';

CREATE TABLE t_frozen (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen VALUES (1);
ALTER TABLE t_frozen ADD COLUMN y UInt32;
ALTER TABLE t_frozen MODIFY COLUMN y DEFAULT 7;
INSERT INTO t_frozen (x) VALUES (2);
SELECT * FROM t_frozen ORDER BY x;
SELECT 'mutation', command FROM system.mutations
WHERE database = currentDatabase() AND table = 't_frozen' ORDER BY mutation_id;

DROP TABLE t_frozen;

SELECT '-- REMOVE DEFAULT';

CREATE TABLE t_frozen (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen VALUES (1);
ALTER TABLE t_frozen ADD COLUMN y UInt32 DEFAULT 5;
ALTER TABLE t_frozen MODIFY COLUMN y REMOVE DEFAULT;
INSERT INTO t_frozen (x) VALUES (2);
SELECT * FROM t_frozen ORDER BY x;

DROP TABLE t_frozen;

SELECT '-- MATERIALIZED, and a change of the kind of the default';

CREATE TABLE t_frozen (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen VALUES (1);
ALTER TABLE t_frozen ADD COLUMN y UInt32 MATERIALIZED 10;
ALTER TABLE t_frozen MODIFY COLUMN y MATERIALIZED 20;
INSERT INTO t_frozen (x) VALUES (2);
SELECT x, y FROM t_frozen ORDER BY x;
ALTER TABLE t_frozen MODIFY COLUMN y DEFAULT 30;
INSERT INTO t_frozen (x) VALUES (3);
SELECT x, y FROM t_frozen ORDER BY x;

DROP TABLE t_frozen;

SELECT '-- The frozen expression is converted to the type the column had';

CREATE TABLE t_frozen (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen VALUES (1);
ALTER TABLE t_frozen
    ADD COLUMN d Date DEFAULT '2020-01-02',
    ADD COLUMN a Array(UInt16) DEFAULT [1, 2, 3],
    ADD COLUMN n Nullable(UInt8) DEFAULT 1 + 2,
    ADD COLUMN t Tuple(a UInt8, b String) DEFAULT (4, 'four'),
    ADD COLUMN lc LowCardinality(String) DEFAULT concat('a', 'b');
ALTER TABLE t_frozen
    MODIFY COLUMN d DEFAULT '2021-03-04',
    MODIFY COLUMN a DEFAULT [],
    MODIFY COLUMN n DEFAULT NULL,
    MODIFY COLUMN t DEFAULT (0, ''),
    MODIFY COLUMN lc DEFAULT 'c';
INSERT INTO t_frozen (x) VALUES (2);
SELECT * FROM t_frozen ORDER BY x;
SELECT '-- Subcolumns';
SELECT x, a.size0, n.null, t.a, t.b FROM t_frozen ORDER BY x;
SELECT x FROM t_frozen WHERE t.b = 'four' AND length(a) = 3 AND n IS NOT NULL ORDER BY x;

DROP TABLE t_frozen;

SELECT '-- The type is changed together with the default, and later';

CREATE TABLE t_frozen (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen VALUES (1);
ALTER TABLE t_frozen ADD COLUMN y UInt32 DEFAULT 5, ADD COLUMN z String DEFAULT '42';
ALTER TABLE t_frozen MODIFY COLUMN y UInt64 DEFAULT 6, MODIFY COLUMN z DEFAULT '43';
INSERT INTO t_frozen (x) VALUES (2);
SELECT *, toTypeName(y), toTypeName(z) FROM t_frozen ORDER BY x;
ALTER TABLE t_frozen MODIFY COLUMN z UInt16;
INSERT INTO t_frozen (x) VALUES (3);
SELECT *, toTypeName(y), toTypeName(z) FROM t_frozen ORDER BY x;

DROP TABLE t_frozen;

SELECT '-- RENAME COLUMN keeps the frozen default';

CREATE TABLE t_frozen (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen VALUES (1);
ALTER TABLE t_frozen ADD COLUMN y String DEFAULT 'Hello';
ALTER TABLE t_frozen MODIFY COLUMN y DEFAULT 'World';
ALTER TABLE t_frozen RENAME COLUMN y TO z;
INSERT INTO t_frozen (x) VALUES (2);
SELECT * FROM t_frozen ORDER BY x;

SELECT '-- MATERIALIZE COLUMN writes the frozen values';
ALTER TABLE t_frozen MATERIALIZE COLUMN z;
SELECT * FROM t_frozen ORDER BY x;
SELECT 'parts', countIf(column = 'x'), 'parts that store z', countIf(column = 'z') FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_frozen' AND active AND column IN ('x', 'z');

DROP TABLE t_frozen;

SELECT '-- CLEAR COLUMN and DROP COLUMN discard the frozen default';

CREATE TABLE t_frozen (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen VALUES (1);
ALTER TABLE t_frozen ADD COLUMN y String DEFAULT 'Hello', ADD COLUMN z String DEFAULT 'Hello';
ALTER TABLE t_frozen MODIFY COLUMN y DEFAULT 'World', MODIFY COLUMN z DEFAULT 'World';
SELECT * FROM t_frozen ORDER BY x;
ALTER TABLE t_frozen CLEAR COLUMN y;
ALTER TABLE t_frozen DROP COLUMN z;
ALTER TABLE t_frozen ADD COLUMN z String DEFAULT 'New';
SELECT * FROM t_frozen ORDER BY x;

DROP TABLE t_frozen;

SELECT '-- An UPDATE of the column itself starts from the frozen values';

CREATE TABLE t_frozen (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen VALUES (1), (2);
ALTER TABLE t_frozen ADD COLUMN y String DEFAULT 'Hello';
ALTER TABLE t_frozen MODIFY COLUMN y DEFAULT 'World';
ALTER TABLE t_frozen UPDATE y = 'Updated' WHERE x = 2;
SELECT * FROM t_frozen ORDER BY x;

DROP TABLE t_frozen;

SELECT '-- A default that reads other columns or is not deterministic is not frozen';

CREATE TABLE t_frozen (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen VALUES (1);
ALTER TABLE t_frozen ADD COLUMN y UInt32 DEFAULT x + 1, ADD COLUMN z UInt32 DEFAULT rand() % 1 + 5;
ALTER TABLE t_frozen MODIFY COLUMN y DEFAULT x + 100, MODIFY COLUMN z DEFAULT 6;
SELECT * FROM t_frozen ORDER BY x;
SELECT 'mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_frozen';

DROP TABLE t_frozen;

SELECT '-- Neither is a default of a column of a Nested data structure: its arrays take the sizes of the other columns';

CREATE TABLE t_frozen (x UInt8, `n.a` Array(UInt8)) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen VALUES (1, [1, 2]);
ALTER TABLE t_frozen ADD COLUMN `n.b` Array(String);
SELECT * FROM t_frozen ORDER BY x;
ALTER TABLE t_frozen MODIFY COLUMN `n.b` DEFAULT arrayMap(v -> 'b', `n.a`);
SELECT * FROM t_frozen ORDER BY x;
SELECT 'mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_frozen';

DROP TABLE t_frozen;

SELECT '-- The setting is disabled';

CREATE TABLE t_frozen (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen VALUES (1);
ALTER TABLE t_frozen ADD COLUMN y String DEFAULT 'Hello';
ALTER TABLE t_frozen MODIFY COLUMN y DEFAULT 'World' SETTINGS freeze_column_defaults_on_alter = 0;
SELECT * FROM t_frozen ORDER BY x;
SELECT 'mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_frozen';

SELECT '-- The ALTER creates a mutation, which allow_non_metadata_alters = 0 forbids';
ALTER TABLE t_frozen MODIFY COLUMN y DEFAULT 'Hello' SETTINGS allow_non_metadata_alters = 0; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_frozen MODIFY COLUMN y DEFAULT 'Hello' SETTINGS allow_non_metadata_alters = 0, freeze_column_defaults_on_alter = 0;
SELECT * FROM t_frozen ORDER BY x;

SELECT '-- The command of the mutation cannot be used in a query';
ALTER TABLE t_frozen FREEZE COLUMN DEFAULT y String DEFAULT 'Hello'; -- { serverError INCORRECT_QUERY }
SELECT formatQuerySingleLine('ALTER TABLE t FREEZE COLUMN DEFAULT y String DEFAULT concat(\'a\', \'b\'), FREEZE COLUMN DEFAULT `z z` Array(Nullable(UInt8))');

DROP TABLE t_frozen;
