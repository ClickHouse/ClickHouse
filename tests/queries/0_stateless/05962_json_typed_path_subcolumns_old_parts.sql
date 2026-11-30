-- Tags: no-fasttest, no-random-merge-tree-settings, no-replicated-database, no-shared-merge-tree
-- no-fasttest: needs the JSON type.
-- no-random-merge-tree-settings: the tables need their part types.
-- no-replicated-database, no-shared-merge-tree: the mutation must stay pending, and SYSTEM STOP MERGES stops it on one replica only.

-- Subcolumns (`.null`, `.size0`) of typed paths of a JSON column read from parts written before the paths were typed:
-- the functions rewritten to them by `optimize_functions_to_subcolumns` must give the same results as without it.

SET enable_json_type = 1;

DROP TABLE IF EXISTS t_json_wide;
DROP TABLE IF EXISTS t_json_compact;
DROP TABLE IF EXISTS t_json_packed;
DROP TABLE IF EXISTS t_json_mutation;

SET enable_json_lazy_type_hints = 1;

CREATE TABLE t_json_wide (id UInt64, j JSON) ENGINE = MergeTree ORDER BY id
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 4;
CREATE TABLE t_json_compact (id UInt64, j JSON) ENGINE = MergeTree ORDER BY id
    SETTINGS min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000, index_granularity = 4;
CREATE TABLE t_json_packed (id UInt64, j JSON) ENGINE = MergeTree ORDER BY id
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = '1G', index_granularity = 4;

-- p and n.x are present in rows 0, 3, 6, 9 (null in rows 3 and 9), arr is non-empty in even rows, an holds a null in rows 0, 3, 6, 9.
INSERT INTO t_json_wide SELECT number, multiIf(
    number % 6 = 0, '{"p": ' || toString(number) || ', "n": {"x": ' || toString(number) || '}, "arr": ["a", "b"], "an": [null, "z"]}',
    number % 6 = 3, '{"p": null, "n": {"x": null}, "arr": [], "an": [null]}',
    number % 2 = 0, '{"arr": ["c"], "an": ["y"]}',
    '{"q": 1}') FROM numbers(12);
INSERT INTO t_json_compact SELECT * FROM t_json_wide;
INSERT INTO t_json_packed SELECT * FROM t_json_wide;

SELECT 'old parts', table, part_type, part_storage_type FROM system.parts WHERE database = currentDatabase() AND table LIKE 't_json_%' AND active ORDER BY table;

ALTER TABLE t_json_wide MODIFY COLUMN j JSON(p Nullable(Int64), n.x Nullable(Int64), arr Array(String), an Array(Nullable(String)));
ALTER TABLE t_json_compact MODIFY COLUMN j JSON(p Nullable(Int64), n.x Nullable(Int64), arr Array(String), an Array(Nullable(String)));
ALTER TABLE t_json_packed MODIFY COLUMN j JSON(p Nullable(Int64), n.x Nullable(Int64), arr Array(String), an Array(Nullable(String)));
SELECT 'mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table LIKE 't_json_%';

-- A new part, written with the typed paths.
INSERT INTO t_json_wide VALUES (100, '{"p": 7, "n": {"x": null}, "arr": ["d"], "an": [null, null]}'), (101, '{"q": 2}');
INSERT INTO t_json_compact VALUES (100, '{"p": 7, "n": {"x": null}, "arr": ["d"], "an": [null, null]}'), (101, '{"q": 2}');
INSERT INTO t_json_packed VALUES (100, '{"p": 7, "n": {"x": null}, "arr": ["d"], "an": [null, null]}'), (101, '{"q": 2}');

SELECT 'agg', 'wide', 0, countIf(j.p IS NULL), countIf(j.p IS NOT NULL), countIf(isNull(j.p)), countIf(isNotNull(j.p)), count(j.p),
    countIf(j.n.x IS NULL), count(j.n.x), countIf(empty(j.arr)), countIf(notEmpty(j.arr)), sum(length(j.arr)),
    countIf(notEmpty(j.an)), sum(length(j.an))
FROM t_json_wide SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'agg', 'wide', 1, countIf(j.p IS NULL), countIf(j.p IS NOT NULL), countIf(isNull(j.p)), countIf(isNotNull(j.p)), count(j.p),
    countIf(j.n.x IS NULL), count(j.n.x), countIf(empty(j.arr)), countIf(notEmpty(j.arr)), sum(length(j.arr)),
    countIf(notEmpty(j.an)), sum(length(j.an))
FROM t_json_wide SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'agg', 'compact', 1, countIf(j.p IS NULL), countIf(j.p IS NOT NULL), countIf(isNull(j.p)), countIf(isNotNull(j.p)), count(j.p),
    countIf(j.n.x IS NULL), count(j.n.x), countIf(empty(j.arr)), countIf(notEmpty(j.arr)), sum(length(j.arr)),
    countIf(notEmpty(j.an)), sum(length(j.an))
FROM t_json_compact SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'agg', 'packed', 1, countIf(j.p IS NULL), countIf(j.p IS NOT NULL), countIf(isNull(j.p)), countIf(isNotNull(j.p)), count(j.p),
    countIf(j.n.x IS NULL), count(j.n.x), countIf(empty(j.arr)), countIf(notEmpty(j.arr)), sum(length(j.arr)),
    countIf(notEmpty(j.an)), sum(length(j.an))
FROM t_json_packed SETTINGS optimize_functions_to_subcolumns = 1;

SELECT 'direct', id, j.p.null, j.n.x.null, j.arr.size0, j.an.size0, j.an.null FROM t_json_compact WHERE id IN (0, 1, 3, 100) ORDER BY id;

SELECT 'where', arraySort(groupArray(id)) FROM t_json_wide WHERE j.p IS NOT NULL SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'where', arraySort(groupArray(id)) FROM t_json_wide WHERE j.p IS NOT NULL SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'prewhere', arraySort(groupArray(id)) FROM t_json_compact PREWHERE j.n.x IS NULL AND notEmpty(j.arr) SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'prewhere', arraySort(groupArray(id)) FROM t_json_compact PREWHERE j.n.x IS NULL AND notEmpty(j.arr) SETTINGS optimize_functions_to_subcolumns = 0;
SELECT 'prewhere', arraySort(groupArray((id, j.p))) FROM t_json_packed PREWHERE isNotNull(j.p) WHERE length(j.an) > 0 SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'prewhere', arraySort(groupArray((id, j.p))) FROM t_json_packed PREWHERE isNotNull(j.p) WHERE length(j.an) > 0 SETTINGS optimize_functions_to_subcolumns = 0;

-- A merge writes the typed paths; the results stay the same.
OPTIMIZE TABLE t_json_wide FINAL;
SELECT 'merged', 1, countIf(j.p IS NULL), countIf(j.p IS NOT NULL), countIf(isNull(j.p)), countIf(isNotNull(j.p)), count(j.p),
    countIf(j.n.x IS NULL), count(j.n.x), countIf(empty(j.arr)), countIf(notEmpty(j.arr)), sum(length(j.arr)),
    countIf(notEmpty(j.an)), sum(length(j.an))
FROM t_json_wide SETTINGS optimize_functions_to_subcolumns = 1;

-- Parts that a mutation adding the typed paths has not rewritten: while it is pending, and after it is killed.
CREATE TABLE t_json_mutation (id UInt64, j JSON) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_json_mutation SELECT number, if(number % 2 = 0, '{"p": 1, "arr": ["a"]}', '{"q": 1}') FROM numbers(10);
SYSTEM STOP MERGES t_json_mutation;
ALTER TABLE t_json_mutation MODIFY COLUMN j JSON(p Nullable(Int64), arr Array(String))
    SETTINGS enable_json_lazy_type_hints = 0, alter_sync = 0, mutations_sync = 0;
SELECT 'pending', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_json_mutation' AND NOT is_done;
SELECT 'pending', countIf(j.p IS NULL), count(j.p), countIf(notEmpty(j.arr)) FROM t_json_mutation SETTINGS optimize_functions_to_subcolumns = 1;
KILL MUTATION WHERE database = currentDatabase() AND table = 't_json_mutation' SYNC FORMAT Null;
SELECT 'killed', count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_json_mutation' AND NOT is_done;
SELECT 'killed', countIf(j.p IS NULL), count(j.p), countIf(notEmpty(j.arr)) FROM t_json_mutation SETTINGS optimize_functions_to_subcolumns = 1;
SELECT 'killed', countIf(j.p IS NULL), count(j.p), countIf(notEmpty(j.arr)) FROM t_json_mutation SETTINGS optimize_functions_to_subcolumns = 0;

DROP TABLE t_json_mutation;
DROP TABLE t_json_wide;
DROP TABLE t_json_compact;
DROP TABLE t_json_packed;
