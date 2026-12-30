-- Tags: no-replicated-database
-- Tag no-replicated-database: a `Replicated` database rejects columns that collide under `basic`, which the test adds

-- A mutation keeps the naming scheme of the part it changes, and only a merge moves a part to the scheme of the
-- table. While a part of another scheme is active, ALTER checks the new structure against that scheme too.

DROP TABLE IF EXISTS t_mutation_naming;

-- CI randomizes hashing and sparse serialization, and both change the file set, so they are pinned.
CREATE TABLE t_mutation_naming (id UInt64, a Array(UInt64), b Array(UInt64)) ENGINE = MergeTree ORDER BY id
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, substream_naming_version = 'basic',
             replace_long_file_name_to_hash = 0, ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO t_mutation_naming VALUES (1, [1, 2], [3]), (2, [4], [5, 6]);
ALTER TABLE t_mutation_naming MODIFY SETTING substream_naming_version = 'namespaced';

SELECT 'mutation of one column';
ALTER TABLE t_mutation_naming UPDATE a = arrayMap(x -> x + 10, a) WHERE id = 1 SETTINGS mutations_sync = 2;
SELECT id, a, b FROM t_mutation_naming ORDER BY id;
SELECT column, arraySort(groupArrayDistinct(f)) FROM
    (SELECT column, arrayJoin(filenames) AS f FROM system.parts_columns
     WHERE database = currentDatabase() AND table = 't_mutation_naming' AND active AND column IN ('a', 'b'))
    GROUP BY column ORDER BY column;

SELECT 'mutation of all columns';
ALTER TABLE t_mutation_naming DELETE WHERE id = 2 SETTINGS mutations_sync = 2;
SELECT id, a, b FROM t_mutation_naming ORDER BY id;
SELECT column, arraySort(groupArrayDistinct(f)) FROM
    (SELECT column, arrayJoin(filenames) AS f FROM system.parts_columns
     WHERE database = currentDatabase() AND table = 't_mutation_naming' AND active AND column IN ('a', 'b'))
    GROUP BY column ORDER BY column;

-- The element `b` of `a` and the element `a.b` share a file under 'basic' only.
SELECT 'structure that collides under the scheme of an active part';
ALTER TABLE t_mutation_naming ADD COLUMN c Tuple(a Tuple(b UInt64), `a.b` UInt64); -- { serverError BAD_ARGUMENTS }

SELECT 'merge moves the part to the scheme of the table';
INSERT INTO t_mutation_naming VALUES (3, [7], [8]);
OPTIMIZE TABLE t_mutation_naming FINAL;
SELECT id, a, b FROM t_mutation_naming ORDER BY id;
SELECT column, arraySort(groupArrayDistinct(f)) FROM
    (SELECT column, arrayJoin(filenames) AS f FROM system.parts_columns
     WHERE database = currentDatabase() AND table = 't_mutation_naming' AND active AND column IN ('a', 'b'))
    GROUP BY column ORDER BY column;

SELECT 'the structure fits once no part of the old scheme is active';
ALTER TABLE t_mutation_naming ADD COLUMN c Tuple(a Tuple(b UInt64), `a.b` UInt64);
INSERT INTO t_mutation_naming VALUES (4, [9], [10], ((11), 12));
SELECT id, c FROM t_mutation_naming ORDER BY id;

DROP TABLE t_mutation_naming;
