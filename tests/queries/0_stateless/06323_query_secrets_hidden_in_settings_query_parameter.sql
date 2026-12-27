-- Tags: no-fasttest
-- Tag justification:
--   no-fasttest: the fast test build has no `Kafka` engine, whose `kafka_sasl_password` it then does not hide.

-- A query parameter bound in `SETTINGS` for a placeholder that the query hides is hidden in the logged query too,
-- and the other bindings stay visible.

SELECT length(encrypt('aes-128-ecb', 'x', {k:String})), {v:String}
SETTINGS param_k = 'K06323_SETTING16', param_v = 'visible_06323', log_formatted_queries = 1
FORMAT Null;

-- The settings of an `INSERT` are formatted before its `SELECT`, and those of the `SELECT` after it.
CREATE TABLE t_06323 (s String) ENGINE = Memory;
INSERT INTO t_06323 SETTINGS param_k = 'K06323_INSERT_16' SELECT encrypt('aes-128-ecb', 'x', {k:String});
INSERT INTO t_06323 SELECT encrypt('aes-128-ecb', 'x', {k:String}) SETTINGS param_k = 'K06323_SELECT_16';
DROP TABLE t_06323;

-- A query that fails because another parameter is not set.
SELECT encrypt('aes-128-ecb', 'x', {k:String}), {missing:UInt64} SETTINGS param_k = 'K06323_FAILING16'; -- { serverError UNKNOWN_QUERY_PARAMETER }
SELECT {missing:UInt64}, encrypt('aes-128-ecb', 'x', {k:String}) SETTINGS param_k = 'K06323_BEFORE_16'; -- { serverError UNKNOWN_QUERY_PARAMETER }

-- A short value.
SELECT length(encrypt('aes-128-ecb', {s:String}, '0123456789abcdef')) SETTINGS param_s = 'K06323' FORMAT Null;
SELECT length(encrypt('aes-128-ecb', {s:String}, '0123456789abcdef')) SETTINGS param_s = 'K\'06323' FORMAT Null;

-- A collection bound to a `String` placeholder, which reads its quotes unescaped.
SELECT length(encrypt('aes-128-ecb', 'x', {k:String})) SETTINGS param_k = ['K06323''COLL1'] FORMAT Null;

-- A value padded by its type.
SELECT length(encrypt('aes-128-ecb', {s:FixedString(32)}, '0123456789abcdef')) SETTINGS param_s = 'K06323_FIXED' FORMAT Null;

-- An `Identifier` placeholder, in a query that fails before it is substituted.
SELECT {missing:UInt64}, encrypt('aes-128-ecb', 'x', {k:Identifier}) SETTINGS param_k = 'K06323_IDENTIFY'; -- { serverError UNKNOWN_QUERY_PARAMETER }
SELECT {missing:UInt64}, encrypt('aes-128-ecb', 'x', {k1:Identifier}.{k2:Identifier}) SETTINGS param_k1 = 'K06323_COMPOUND1', param_k2 = 'K06323_COMPOUND2'; -- { serverError UNKNOWN_QUERY_PARAMETER }

-- A placeholder as the value of a hidden engine setting.
CREATE TABLE t_06323_kafka (x UInt8) ENGINE = Kafka SETTINGS kafka_broker_list = {missing:String}, kafka_sasl_password = {p:String} SETTINGS param_p = 'K06323_KAFKA_PASS'; -- { serverError UNKNOWN_QUERY_PARAMETER }

-- A placeholder in a `disk` configuration, which is hidden in part and does not support placeholders.
CREATE TABLE t_06323_disk (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS disk = disk(type = 's3', endpoint = 'https://example.com/bucket/', secret_access_key = {p:String}) SETTINGS param_p = 'K06323_DISK_SECRET'; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_06323_disk (x UInt8) ENGINE = MergeTree ORDER BY {missing:UInt64} SETTINGS disk = disk(type = 's3', endpoint = 'https://example.com/bucket/', secret_access_key = {p:String}) SETTINGS param_p = 'K06323_DISK_EARLY'; -- { serverError UNKNOWN_QUERY_PARAMETER }

SYSTEM FLUSH LOGS query_log;

SELECT type, extract(query, 'SETTINGS .*'), extract(formatted_query, 'SETTINGS .*')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart'
    AND (query LIKE 'SELECT length(encrypt%' OR query LIKE 'INSERT INTO t_06323%' OR query LIKE 'SELECT encrypt%' OR query LIKE 'SELECT {missing%' OR query LIKE 'CREATE TABLE t_06323_kafka%')
ORDER BY event_time_microseconds;

SELECT type, extract(query, 'param_p = .*')
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart' AND query LIKE 'CREATE TABLE t_06323_disk%'
ORDER BY event_time_microseconds;

SELECT 'leaks', count()
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase()
    AND (query LIKE '%K06323%' OR formatted_query LIKE '%K06323%') AND query NOT LIKE '%system.query_log%';
