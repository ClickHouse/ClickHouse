-- `JoinStepLogicalLookup` cannot be serialized, so the lookup-index direct join must be declined when the plan
-- may be split and shipped to other nodes by `make_distributed_plan`.

SET enable_analyzer = 1;
SET allow_experimental_lookup_index = 1;
SET max_rows_in_join = 0, max_bytes_in_join = 0;
SET enable_parallel_replicas = 0, serialize_query_plan = 0, make_distributed_plan = 0;

DROP TABLE IF EXISTS lookup_dist_fact;
DROP TABLE IF EXISTS lookup_dist_dim;

CREATE TABLE lookup_dist_fact (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE lookup_dist_dim (id UInt64, v UInt64, LOOKUP INDEX j (id) TYPE table_join) ENGINE = MergeTree ORDER BY id;
INSERT INTO lookup_dist_fact VALUES (1), (2);
INSERT INTO lookup_dist_dim VALUES (1, 10);

SELECT 'local', countIf(explain LIKE '%DirectKeyValueJoin%') > 0 FROM (
    EXPLAIN SELECT f.id, d.v FROM lookup_dist_fact AS f LEFT ANY JOIN lookup_dist_dim AS d USING (id)
    SETTINGS join_algorithm = 'direct,hash');

SELECT 'distributed plan', countIf(explain LIKE '%DirectKeyValueJoin%') > 0 FROM (
    EXPLAIN SELECT f.id, d.v FROM lookup_dist_fact AS f LEFT ANY JOIN lookup_dist_dim AS d USING (id)
    SETTINGS join_algorithm = 'direct,hash', make_distributed_plan = 1);

DROP TABLE lookup_dist_fact;
DROP TABLE lookup_dist_dim;
