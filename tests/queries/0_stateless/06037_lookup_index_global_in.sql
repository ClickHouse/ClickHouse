-- `GLOBAL IN` must not use the `table_set` lookup index: the set built on the initiator
-- is shipped to the shards as an external table, which requires a subquery-backed set.

SET enable_analyzer = 1;
SET allow_experimental_lookup_index = 1;
-- The `query_log` check below expects only the shard queries, not the queries of parallel replicas.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS lookup_global_in_dim;
DROP TABLE IF EXISTS lookup_global_in_fact;

CREATE TABLE lookup_global_in_dim
(
    id UInt64,
    LOOKUP INDEX idx_set (id) TYPE table_set
)
ENGINE = MergeTree
ORDER BY id;

CREATE TABLE lookup_global_in_fact
(
    id UInt64,
    payload String
)
ENGINE = MergeTree
ORDER BY id;

INSERT INTO lookup_global_in_dim VALUES (1), (3);
INSERT INTO lookup_global_in_fact VALUES (1, 'x'), (2, 'y'), (3, 'z');

SELECT id, payload
FROM remote('127.0.0.{1,2}', currentDatabase(), lookup_global_in_fact)
WHERE id GLOBAL IN lookup_global_in_dim
ORDER BY id;

SELECT '--';

SELECT id, payload
FROM remote('127.0.0.{1,2}', currentDatabase(), lookup_global_in_fact)
WHERE id GLOBAL IN (SELECT id FROM lookup_global_in_dim)
ORDER BY id;

SELECT '--';

-- The set built on the initiator is shipped to the shards as an external table.
SELECT id
FROM remote('127.0.0.{1,2}', currentDatabase(), lookup_global_in_fact)
WHERE id GLOBAL IN lookup_global_in_dim
ORDER BY id
SETTINGS log_comment = '06037_lookup_index_global_in', prefer_localhost_replica = 0
FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT count() > 0, countIf(query LIKE '%GLOBAL IN (`\\_data\\_%') = count()
FROM system.query_log
WHERE event_date >= yesterday()
    AND type = 'QueryFinish'
    AND NOT is_initial_query
    AND initial_query_id IN
    (
        SELECT query_id
        FROM system.query_log
        WHERE event_date >= yesterday()
            AND type = 'QueryFinish'
            AND is_initial_query
            AND current_database = currentDatabase()
            AND log_comment = '06037_lookup_index_global_in'
    );

DROP TABLE lookup_global_in_dim;
DROP TABLE lookup_global_in_fact;
