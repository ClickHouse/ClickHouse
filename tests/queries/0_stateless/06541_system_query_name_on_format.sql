-- `SYSTEM` queries accept `ON CLUSTER` before the name of the object, so a table or database named `ON` must keep its quotes.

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
        'SYSTEM SYNC DATABASE REPLICA `on`'
    ])) AS q,
    formatQuerySingleLine(q) = q;
