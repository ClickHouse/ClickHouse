-- `SYSTEM` queries accept `ON CLUSTER` before the name of the object, so a table or database named `ON` must keep its quotes.
-- After `SELECT DISTINCT`, a name `on` without quotes is parsed as the `DISTINCT ON` clause.

SELECT
    formatQuerySingleLine(arrayJoin([
        'SYSTEM FLUSH LOGS `ON`',
        'SYSTEM FLUSH LOGS `on`.t',
        'SYSTEM FLUSH LOGS `On`.`oN`',
        'SYSTEM FLUSH LOGS query_log, `ON`',
        'SYSTEM FLUSH ASYNC INSERT QUEUE `ON`',
        'SYSTEM FLUSH ASYNC INSERT QUEUE `on`.t',
        'SYSTEM FLUSH ASYNC INSERT QUEUE `On`.`oN`',
        'SYSTEM FLUSH ASYNC INSERT QUEUE query_log, `ON`',
        'SYSTEM FLUSH LOGS ON CLUSTER c',
        'SYSTEM FLUSH LOGS ON CLUSTER c query_log',
        'SYSTEM FLUSH LOGS ON CLUSTER c `on`.t',
        'SYSTEM FLUSH ASYNC INSERT QUEUE ON CLUSTER c',
        'SYSTEM FLUSH ASYNC INSERT QUEUE ON CLUSTER c query_log',
        'SYSTEM FLUSH ASYNC INSERT QUEUE ON CLUSTER c `on`.t',
        'SYSTEM FLUSH LOGS query_log, system.part_log',
        'SYSTEM RESTART DISK `on`',
        'SYSTEM STOP MERGES `on`',
        'SYSTEM RELOAD DICTIONARY `on`.d',
        'SYSTEM SYNC DATABASE REPLICA `on`',
        'SELECT DISTINCT `on` FROM t',
        'SELECT DISTINCT `on`(b) + 1 FROM t'
    ])) AS q,
    formatQuerySingleLine(q) = q;

-- The quotes are also kept in the table definition stored on disk and in Keeper.
DROP TABLE IF EXISTS t_column_on SYNC;
CREATE TABLE t_column_on (`on` UInt8) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_column_on', 'r1') ORDER BY `on`;
INSERT INTO t_column_on VALUES (5);
DETACH TABLE t_column_on;
ATTACH TABLE t_column_on;
SELECT `on` FROM t_column_on;
DROP TABLE t_column_on SYNC;
