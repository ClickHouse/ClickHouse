-- A child of a `Merge` read decides `make_distributed_plan` for itself: a dictionary used by a column of one child
-- neither fails nor keeps local the distributed read of another child, before or after it.

-- The reads are distributed whatever their size.
SET enable_parallel_replicas = 0, distributed_plan_execute_locally = 1, distributed_plan_max_rows_to_broadcast = 0,
    distributed_plan_default_reader_bucket_count = 3, explain_query_plan_default = 'legacy';

CREATE TABLE src_06314 (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
INSERT INTO src_06314 VALUES (4, 'd');
CREATE DICTIONARY dict_06314 (k UInt64, v String)
PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'src_06314' DB currentDatabase()))
LAYOUT(FLAT())
LIFETIME(0);

CREATE TABLE a_06314 (x UInt64, d String) ENGINE = MergeTree ORDER BY x;
CREATE TABLE b_06314 (x UInt64, d String DEFAULT dictGet('dict_06314', 'v', x)) ENGINE = MergeTree ORDER BY x;
CREATE TABLE c_06314 (x UInt64, d String) ENGINE = MergeTree ORDER BY x;
CREATE TABLE d_06314 (x UInt64, d String ALIAS dictGet('dict_06314', 'v', x)) ENGINE = MergeTree ORDER BY x;
CREATE TABLE e_06314 (x UInt64, d String) ENGINE = MergeTree ORDER BY x;
INSERT INTO a_06314 VALUES (1, 'a');
INSERT INTO b_06314 (x, d) VALUES (2, 'b');
INSERT INTO c_06314 VALUES (3, 'c');
INSERT INTO d_06314 VALUES (4);
INSERT INTO e_06314 VALUES (5, 'e');

-- The children with the dictionary run locally, the children before and after them are distributed.
SELECT countIf(explain LIKE '%Exchange%') FROM (EXPLAIN SELECT d FROM merge(currentDatabase(), '^b_06314$') SETTINGS make_distributed_plan = 1);
SELECT countIf(explain LIKE '%Exchange%') > 0 FROM (EXPLAIN SELECT d FROM merge(currentDatabase(), '^[ab]_06314$') SETTINGS make_distributed_plan = 1);
SELECT countIf(explain LIKE '%Exchange%') > 0 FROM (EXPLAIN SELECT d FROM merge(currentDatabase(), '^[bc]_06314$') SETTINGS make_distributed_plan = 1);
SELECT countIf(explain LIKE '%Exchange%') FROM (EXPLAIN SELECT d FROM merge(currentDatabase(), '^d_06314$') SETTINGS make_distributed_plan = 1);
SELECT countIf(explain LIKE '%Exchange%') > 0 FROM (EXPLAIN SELECT d FROM merge(currentDatabase(), '^[de]_06314$') SETTINGS make_distributed_plan = 1);
SELECT d FROM merge(currentDatabase(), '^[a-e]_06314$') ORDER BY d SETTINGS make_distributed_plan = 1;

DROP TABLE a_06314;
DROP TABLE b_06314;
DROP TABLE c_06314;
DROP TABLE d_06314;
DROP TABLE e_06314;
DROP DICTIONARY dict_06314;
DROP TABLE src_06314;
