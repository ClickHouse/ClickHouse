-- Tags: zookeeper

-- A null check of a non-nullable column is folded into a constant, and an aggregate projection can serve a query
-- by this constant only from the projection parts which record that their states were computed from the non-nullable
-- column. The record is written with the projection part and has to be kept by everything that keeps the part.

SET optimize_use_projections = 1;

DROP TABLE IF EXISTS projection_null_check_record;
CREATE TABLE projection_null_check_record
(
    id UInt64,
    x UInt8,
    `a\tb\nc` String,
    y UInt8,
    PROJECTION p (SELECT countIf(isNull(x)), countIf(isNotNull(`a\tb\nc`)), sum(id))
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0;

INSERT INTO projection_null_check_record VALUES (1, 1, 'a', 1), (2, 2, 'b', 2);
INSERT INTO projection_null_check_record VALUES (3, 3, 'c', 3);

-- Every part is read from the projection: the plan has one read, and it is the read of the projection.
SELECT 'insert';
SELECT countIf(isNull(x)), countIf(isNotNull(`a\tb\nc`)), sum(id) FROM projection_null_check_record
SETTINGS force_optimize_projection = 1;
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%'), countIf(explain LIKE '%ReadFromMergeTree%')
FROM (EXPLAIN SELECT countIf(isNull(x)), countIf(isNotNull(`a\tb\nc`)), sum(id) FROM projection_null_check_record
    SETTINGS force_optimize_projection = 1, enable_parallel_replicas = 0);

SELECT 'attach';
ALTER TABLE projection_null_check_record DETACH PARTITION ID 'all';
ALTER TABLE projection_null_check_record ATTACH PARTITION ID 'all';
SELECT countIf(isNull(x)), countIf(isNotNull(`a\tb\nc`)), sum(id) FROM projection_null_check_record
SETTINGS force_optimize_projection = 1;
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%'), countIf(explain LIKE '%ReadFromMergeTree%')
FROM (EXPLAIN SELECT countIf(isNull(x)), countIf(isNotNull(`a\tb\nc`)), sum(id) FROM projection_null_check_record
    SETTINGS force_optimize_projection = 1, enable_parallel_replicas = 0);

-- The mutation does not write the columns of the projection, so it keeps the projection parts as they are.
SELECT 'mutation';
ALTER TABLE projection_null_check_record UPDATE y = y + 1 WHERE 1 SETTINGS mutations_sync = 2;
SELECT countIf(isNull(x)), countIf(isNotNull(`a\tb\nc`)), sum(id), sum(y) FROM projection_null_check_record
SETTINGS optimize_use_projections = 0;
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%'), countIf(explain LIKE '%ReadFromMergeTree%')
FROM (EXPLAIN SELECT countIf(isNull(x)), countIf(isNotNull(`a\tb\nc`)), sum(id) FROM projection_null_check_record
    SETTINGS force_optimize_projection = 1, enable_parallel_replicas = 0);

SELECT 'merge';
OPTIMIZE TABLE projection_null_check_record FINAL;
SELECT count() FROM system.parts
WHERE database = currentDatabase() AND table = 'projection_null_check_record' AND active;
SELECT countIf(isNull(x)), countIf(isNotNull(`a\tb\nc`)), sum(id) FROM projection_null_check_record
SETTINGS force_optimize_projection = 1;
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%'), countIf(explain LIKE '%ReadFromMergeTree%')
FROM (EXPLAIN SELECT countIf(isNull(x)), countIf(isNotNull(`a\tb\nc`)), sum(id) FROM projection_null_check_record
    SETTINGS force_optimize_projection = 1, enable_parallel_replicas = 0);

CHECK TABLE projection_null_check_record SETTINGS check_query_single_value_result = 1;
DROP TABLE projection_null_check_record;

-- A column that was nullable when a part was written is not in the record of this part: the part is read from the
-- table. The column became non-nullable without a mutation of the part, because the part does not store it.
SELECT 'nullable when written';
CREATE TABLE projection_null_check_record (id UInt64) ENGINE = MergeTree ORDER BY id;
SYSTEM STOP MERGES projection_null_check_record;
INSERT INTO projection_null_check_record VALUES (1), (2);
ALTER TABLE projection_null_check_record ADD COLUMN x Nullable(UInt8);
ALTER TABLE projection_null_check_record ADD PROJECTION p (SELECT countIf(isNull(x)), sum(id));
SYSTEM START MERGES projection_null_check_record;
ALTER TABLE projection_null_check_record MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
SYSTEM STOP MERGES projection_null_check_record;
ALTER TABLE projection_null_check_record MODIFY COLUMN x UInt8 DEFAULT 0 SETTINGS alter_sync = 0;
KILL MUTATION WHERE database = currentDatabase() AND table = 'projection_null_check_record' SYNC FORMAT Null;
INSERT INTO projection_null_check_record VALUES (3, 7);
SELECT countIf(isNull(x)), sum(id) FROM projection_null_check_record SETTINGS optimize_use_projections = 0;
SELECT countIf(isNull(x)), sum(id) FROM projection_null_check_record SETTINGS force_optimize_projection = 1;
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%'), countIf(explain LIKE '%ReadFromMergeTree%')
FROM (EXPLAIN SELECT countIf(isNull(x)), sum(id) FROM projection_null_check_record
    SETTINGS force_optimize_projection = 1, enable_parallel_replicas = 0);
-- A merge rebuilds the projection of such a part, and the merged part is read from the projection.
SYSTEM START MERGES projection_null_check_record;
OPTIMIZE TABLE projection_null_check_record FINAL;
SELECT countIf(isNull(x)), sum(id) FROM projection_null_check_record SETTINGS force_optimize_projection = 1;
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%'), countIf(explain LIKE '%ReadFromMergeTree%')
FROM (EXPLAIN SELECT countIf(isNull(x)), sum(id) FROM projection_null_check_record
    SETTINGS force_optimize_projection = 1, enable_parallel_replicas = 0);
DROP TABLE projection_null_check_record;

-- A replica gets the record together with the part it fetches.
SELECT 'fetch';
DROP TABLE IF EXISTS projection_null_check_record_r1;
DROP TABLE IF EXISTS projection_null_check_record_r2;
CREATE TABLE projection_null_check_record_r1 (id UInt64, x UInt8, PROJECTION p (SELECT countIf(isNull(x)), sum(id)))
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/projection_null_check_record', 'r1') ORDER BY id;
INSERT INTO projection_null_check_record_r1 VALUES (1, 1), (2, 2);
CREATE TABLE projection_null_check_record_r2 (id UInt64, x UInt8, PROJECTION p (SELECT countIf(isNull(x)), sum(id)))
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/projection_null_check_record', 'r2') ORDER BY id;
SYSTEM SYNC REPLICA projection_null_check_record_r2;
SELECT countIf(isNull(x)), sum(id) FROM projection_null_check_record_r2 SETTINGS force_optimize_projection = 1;
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%'), countIf(explain LIKE '%ReadFromMergeTree%')
FROM (EXPLAIN SELECT countIf(isNull(x)), sum(id) FROM projection_null_check_record_r2
    SETTINGS force_optimize_projection = 1, enable_parallel_replicas = 0);
DROP TABLE projection_null_check_record_r1;
DROP TABLE projection_null_check_record_r2;
