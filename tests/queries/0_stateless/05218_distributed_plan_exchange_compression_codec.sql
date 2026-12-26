-- Tags: no-fasttest
-- no-fasttest: needs the streaming exchange of the stateless worker configuration.

-- The exchange between the tasks of a distributed plan compresses its packets with the codec of
-- `distributed_plan_exchange_compression_method`. The setting reaches the sending tasks on the workers,
-- not only the initiator. A serializer on every stream ahead of the sinks makes the packets, also on the one
-- stream left after the merge of a sorted gather.
-- The exchange counts the bytes of its Native blocks before compression and the bytes it writes to the
-- sockets, and their relation is the compression ratio of a shuffle or a gather. The checks read both of a
-- run, so every check is about the data that run sent: a total on its own also moves with where the
-- compression frames fall and with which tasks reached the log, neither of which is the codec.

DROP TABLE IF EXISTS t_exchange_codec;
DROP TABLE IF EXISTS t_exchange_codec_start;
-- The granules have a fixed size: the exchange compresses every chunk as its own frame, and with small granules the
-- chunks of a run can be so small that their frames cost more than a higher `ZSTD` level gains.
CREATE TABLE t_exchange_codec (k String, v UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO t_exchange_codec SELECT concat('key ', toString(number % 1000), ' with some repeated words'), number FROM numbers(100000);

-- The log scans below start at this time: in a busy test run the logs hold millions of rows per minute, and a wider
-- scan would hit the read limit of the test profile.
CREATE TABLE t_exchange_codec_start (ts DateTime) ENGINE = Memory;
INSERT INTO t_exchange_codec_start SELECT now();

SET make_distributed_plan = 1, enable_parallel_replicas = 0, max_rows_to_group_by = 0;
SET distributed_plan_default_reader_bucket_count = 2, distributed_plan_default_shuffle_join_bucket_count = 2;
SET log_processors_profiles = 1;

-- The shuffle carries the input rows, which compress well: aggregating before the shuffle would leave
-- one small state per key to send.
SELECT count() FROM (SELECT k, count() FROM t_exchange_codec GROUP BY k)
  SETTINGS distributed_plan_exchange_compression_method = 'NONE', log_comment = '05218_codec_none', distributed_plan_force_shuffle_aggregation = 1;
SELECT count() FROM (SELECT k, count() FROM t_exchange_codec GROUP BY k)
  SETTINGS distributed_plan_exchange_compression_method = 'LZ4', log_comment = '05218_codec_lz4', distributed_plan_force_shuffle_aggregation = 1;
SELECT count() FROM (SELECT k, count() FROM t_exchange_codec GROUP BY k)
  SETTINGS distributed_plan_exchange_compression_method = 'ZSTD', distributed_plan_exchange_zstd_compression_level = 3, log_comment = '05218_codec_zstd', distributed_plan_force_shuffle_aggregation = 1;

-- The window runs on the shuffle buckets with several threads and sends its sorted result to the
-- initiator through a sorted gather: the sending task merges its streams and serializes after the merge.
SET max_threads = 4;
SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v) AS rn FROM t_exchange_codec
  SETTINGS distributed_plan_exchange_compression_method = 'NONE', log_comment = '05218_codec_sink_none' FORMAT Null;
SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v) AS rn FROM t_exchange_codec
  SETTINGS distributed_plan_exchange_compression_method = 'LZ4', log_comment = '05218_codec_sink_lz4' FORMAT Null;
-- The same query at two `ZSTD` levels: the level reaches the sending tasks too.
SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v) AS rn FROM t_exchange_codec
  SETTINGS distributed_plan_exchange_compression_method = 'ZSTD', distributed_plan_exchange_zstd_compression_level = 3, log_comment = '05218_codec_sink_zstd3' FORMAT Null;
SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v) AS rn FROM t_exchange_codec
  SETTINGS distributed_plan_exchange_compression_method = 'ZSTD', distributed_plan_exchange_zstd_compression_level = 19, log_comment = '05218_codec_sink_zstd19' FORMAT Null;

-- The log queries below are not the subject of the test; they run without the distributed plan.
SET make_distributed_plan = 0;

SYSTEM FLUSH LOGS processors_profile_log, query_log;

CREATE VIEW v_exchange_codec AS
SELECT roots.log_comment AS run, profiles.query_id AS task,
    countIf(name = 'StreamingExchangeSerializingTransform') AS serializers,
    countIf(name LIKE 'StreamingExchangeSink%') AS sinks,
    sumIf(output_bytes, name = 'StreamingExchangeSerializingTransform') AS serializer_bytes
FROM system.processors_profile_log AS profiles
INNER JOIN (
    SELECT query_id, log_comment FROM system.query_log
    WHERE event_date >= yesterday() AND event_time >= (SELECT ts FROM t_exchange_codec_start) AND current_database = currentDatabase()
      AND log_comment IN ('05218_codec_none', '05218_codec_lz4', '05218_codec_zstd', '05218_codec_sink_none', '05218_codec_sink_lz4', '05218_codec_sink_zstd3', '05218_codec_sink_zstd19')
      AND type = 'QueryFinish') AS roots ON profiles.initial_query_id = roots.query_id
WHERE event_date >= yesterday() AND event_time >= (SELECT ts FROM t_exchange_codec_start)
GROUP BY run, task;

-- The compression of every run, from the two counters of the exchange: the Native bytes before compression
-- and the bytes written to the sockets. Both come from the same tasks, so a task the log does not have yet
-- drops out of both.
CREATE VIEW v_exchange_codec_bytes AS
SELECT tasks.run AS run,
    sum(task_log.ProfileEvents['StreamingExchangeSerializedBytes']) AS serialized_bytes,
    sum(task_log.ProfileEvents['StreamingExchangeSendBytes']) AS sent_bytes
FROM system.query_log AS task_log
INNER JOIN v_exchange_codec AS tasks ON task_log.query_id = tasks.task
WHERE task_log.event_date >= yesterday() AND task_log.event_time >= (SELECT ts FROM t_exchange_codec_start)
  AND task_log.type = 'QueryFinish'
GROUP BY run;

SELECT 'serializers: every run is measured, NONE does not shrink the packets and LZ4 and ZSTD do:',
    (SELECT countIf(serialized_bytes > 0 AND sent_bytes > 0) FROM v_exchange_codec_bytes) = 7,
    (SELECT sent_bytes >= serialized_bytes FROM v_exchange_codec_bytes WHERE run = '05218_codec_none'),
    (SELECT sent_bytes < serialized_bytes FROM v_exchange_codec_bytes WHERE run = '05218_codec_lz4'),
    (SELECT sent_bytes < serialized_bytes FROM v_exchange_codec_bytes WHERE run = '05218_codec_zstd');

SELECT 'sorted gather: every task with a sink has a serializer, NONE does not shrink the packets and LZ4 does:',
    (SELECT countIf(sinks > 0 AND serializers = 0) FROM v_exchange_codec) = 0,
    (SELECT sent_bytes >= serialized_bytes FROM v_exchange_codec_bytes WHERE run = '05218_codec_sink_none'),
    (SELECT sent_bytes < serialized_bytes FROM v_exchange_codec_bytes WHERE run = '05218_codec_sink_lz4');

-- The tasks run with the codec settings of the initiator, so the level is applied on every sending
-- task: level 19 packs the same packets tighter than level 3.
SELECT 'zstd level: the tasks run with the level of the initiator, both levels shrink the packets, and level 19 packs tighter than level 3:',
    (SELECT countIf(Settings['distributed_plan_exchange_zstd_compression_level'] != '3') FROM system.query_log AS task_log INNER JOIN v_exchange_codec AS tasks ON task_log.query_id = tasks.task
     WHERE event_date >= yesterday() AND event_time >= (SELECT ts FROM t_exchange_codec_start) AND type = 'QueryFinish' AND tasks.run = '05218_codec_sink_zstd3') = 0,
    (SELECT countIf(Settings['distributed_plan_exchange_zstd_compression_level'] != '19') FROM system.query_log AS task_log INNER JOIN v_exchange_codec AS tasks ON task_log.query_id = tasks.task
     WHERE event_date >= yesterday() AND event_time >= (SELECT ts FROM t_exchange_codec_start) AND type = 'QueryFinish' AND tasks.run = '05218_codec_sink_zstd19') = 0,
    (SELECT count() FROM v_exchange_codec WHERE run = '05218_codec_sink_zstd19') > 0,
    (SELECT countIf(sent_bytes < serialized_bytes) FROM v_exchange_codec_bytes
       WHERE run IN ('05218_codec_sink_zstd3', '05218_codec_sink_zstd19')) = 2,
    (SELECT sent_bytes / serialized_bytes FROM v_exchange_codec_bytes WHERE run = '05218_codec_sink_zstd3')
      > (SELECT sent_bytes / serialized_bytes FROM v_exchange_codec_bytes WHERE run = '05218_codec_sink_zstd19');

-- Empty when the checks above pass. Otherwise what every run compressed, so a failing report shows the two
-- counters behind the verdict instead of only a `0`.
SELECT format('{}: serialized_bytes={} sent_bytes={} ratio={}',
        run, toString(serialized_bytes), toString(sent_bytes), toString(sent_bytes / serialized_bytes))
FROM v_exchange_codec_bytes
WHERE (SELECT countIf(serialized_bytes > 0 AND sent_bytes > 0) != 7
        OR minIf(sent_bytes < serialized_bytes, run NOT IN ('05218_codec_none', '05218_codec_sink_none')) = 0
        OR maxIf(sent_bytes < serialized_bytes, run IN ('05218_codec_none', '05218_codec_sink_none')) = 1
        OR minIf(sent_bytes / serialized_bytes, run = '05218_codec_sink_zstd3') <= maxIf(sent_bytes / serialized_bytes, run = '05218_codec_sink_zstd19')
       FROM v_exchange_codec_bytes)
   OR (SELECT countIf(sinks > 0 AND serializers = 0) FROM v_exchange_codec) > 0
ORDER BY run;

DROP VIEW v_exchange_codec_bytes;
DROP VIEW v_exchange_codec;
DROP TABLE t_exchange_codec;
DROP TABLE t_exchange_codec_start;
