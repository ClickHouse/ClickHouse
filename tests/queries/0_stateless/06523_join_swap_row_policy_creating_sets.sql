SET join_algorithm = 'hash', query_plan_join_swap_table = 'auto', use_hash_table_stats_for_join_reordering = 0;
SET enable_parallel_replicas = 0, query_plan_optimize_join_order_randomize = 0, query_plan_optimize_join_order_limit = 2;

DROP ROW POLICY IF EXISTS visible ON items;
DROP TABLE IF EXISTS items;
DROP TABLE IF EXISTS parts;
DROP TABLE IF EXISTS excluded;

CREATE TABLE items (id UInt64, family UInt64) ENGINE = MergeTree ORDER BY (family, id) SETTINGS index_granularity = 512;
CREATE TABLE parts (id UInt64, payload String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE excluded (id UInt64) ENGINE = MergeTree ORDER BY id;

INSERT INTO items SELECT number, intDiv(number, 32) FROM numbers(32768);
INSERT INTO parts SELECT intDiv(number, 4), 'x' FROM numbers(16384);
INSERT INTO excluded VALUES (3200);

CREATE ROW POLICY visible ON items FOR SELECT
    USING id NOT IN (SELECT id FROM excluded) TO CURRENT_USER;

-- The policy leaves 31 of the 32 items in family 100. Build on these rows in either join order.
SELECT count(), sum(position(p.payload, 'x'))
FROM (SELECT id FROM items WHERE family = 100) AS i
INNER ALL JOIN parts AS p ON i.id = p.id
SETTINGS log_comment = 'creating_sets_filtered_left';

SELECT count(), sum(position(p.payload, 'x'))
FROM parts AS p
INNER ALL JOIN (SELECT id FROM items WHERE family = 100) AS i ON i.id = p.id
SETTINGS log_comment = 'creating_sets_filtered_right';

-- Without the family filter, the input with the one-row set is the larger one.
SELECT count(), sum(position(p.payload, 'x'))
FROM parts AS p
INNER ALL JOIN (SELECT id FROM items) AS i ON i.id = p.id
SETTINGS log_comment = 'creating_sets_unfiltered';

SYSTEM FLUSH LOGS query_log;
SELECT DISTINCT log_comment, ProfileEvents['JoinBuildTableRowCount']
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND startsWith(log_comment, 'creating_sets_')
ORDER BY log_comment;

DROP ROW POLICY visible ON items;
DROP TABLE items;
DROP TABLE parts;
DROP TABLE excluded;
