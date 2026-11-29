-- Tags: no-fasttest
-- no-fasttest: `fileCluster` and `s3Cluster` are not in the fast test build.
-- A `PREWHERE` moved onto the wrap of an `IStorageCluster` table in a JOIN becomes the wrap `WHERE`.
-- The outer `WHERE` may throw on what the `PREWHERE` excludes, so the plan-level filter push-down
-- must not bring it to the wrapped read either: there it would be evaluated together with the
-- moved `PREWHERE` on the list of files (virtual columns such as `_file`), on the initiator,
-- or sent to the replicas (`cluster_table_function_pushed_down_filter`), which apply it before `WHERE`.

SET enable_analyzer = 1;
SET query_plan_filter_push_down = 1;
SET query_plan_join_swap_table = 0;
SET enable_join_runtime_filters = 0;
SET enable_parallel_replicas = 0;
SET short_circuit_function_evaluation = 'disable';

-- `length(_file) - 5` is zero for `a.tsv`, which the `PREWHERE` excludes.
INSERT INTO FUNCTION file(currentDatabase() || '_05899/a.tsv', 'TSV', 'n UInt64')
SELECT 0
SETTINGS engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_05899/bb.tsv', 'TSV', 'n UInt64')
SELECT 1
SETTINGS engine_file_truncate_on_insert = 1;

DROP TABLE IF EXISTS t_05899_right;
CREATE TABLE t_05899_right
(
    n UInt64
)
ENGINE = Memory;
INSERT INTO t_05899_right VALUES (0), (1), (2);

SELECT count()
FROM fileCluster(
    'test_cluster_one_shard_two_replicas',
    currentDatabase() || '_05899/*.tsv',
    'TSV',
    'n UInt64') AS l
LEFT JOIN t_05899_right AS r ON l.n = r.n
PREWHERE l._file != 'a.tsv'
WHERE intDiv(1, length(l._file) - 5) > 0;

SELECT count()
FROM
(
    SELECT l.n, r.n
    FROM fileCluster(
        'test_cluster_one_shard_two_replicas',
        currentDatabase() || '_05899/*.tsv',
        'TSV',
        'n UInt64') AS l
    LEFT JOIN t_05899_right AS r ON l.n = r.n
    PREWHERE l._file != 'a.tsv'
    WHERE intDiv(1, length(l._file) - 5) > 0
);

-- The outer `WHERE` is still applied, on the initiator.
SELECT l.n, l._file
FROM fileCluster(
    'test_cluster_one_shard_two_replicas',
    currentDatabase() || '_05899/*.tsv',
    'TSV',
    'n UInt64') AS l
LEFT JOIN t_05899_right AS r ON l.n = r.n
PREWHERE l._file != 'a.tsv'
WHERE length(l._file) = 6
ORDER BY l.n;

SELECT count()
FROM fileCluster(
    'test_cluster_one_shard_two_replicas',
    currentDatabase() || '_05899/*.tsv',
    'TSV',
    'n UInt64') AS l
LEFT JOIN t_05899_right AS r ON l.n = r.n
PREWHERE l._file != 'a.tsv'
WHERE length(l._file) = 5;

-- An object storage cluster function also sends the pushed down filter to the replicas.
-- The right table has no `0` here: filter push-down also derives `intDiv(1, r.n) > 0` for it from `l.n = r.n`.
INSERT INTO FUNCTION s3(s3_conn, filename = currentDatabase() || '_05899.tsv', format = 'TSV', structure = 'n UInt64')
SELECT number
FROM numbers(3)
SETTINGS s3_truncate_on_insert = 1;

TRUNCATE TABLE t_05899_right;
INSERT INTO t_05899_right VALUES (1), (2);

SELECT count()
FROM s3Cluster(
    'test_cluster_one_shard_two_replicas',
    s3_conn,
    filename = currentDatabase() || '_05899.tsv',
    format = 'TSV',
    structure = 'n UInt64') AS l
LEFT JOIN t_05899_right AS r ON l.n = r.n
PREWHERE l.n != 0
WHERE intDiv(1, l.n) > 0
SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;

DROP TABLE t_05899_right;
