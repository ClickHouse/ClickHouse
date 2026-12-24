-- Tags: no-fasttest, zookeeper
-- Tag no-fasttest: the Kafka engine is not built in fasttest
-- Tag zookeeper: the table keeps its offsets in Keeper

SET allow_kafka_offsets_storage_in_keeper = 1;

-- No broker is needed: the table is only created; without a view it does not read.
CREATE TABLE kafka_duplicate_topic (key UInt64) ENGINE = Kafka
SETTINGS kafka_broker_list = '127.0.0.1:9092',
         kafka_topic_list = 'dup_a, dup_a,dup_b,dup_a',
         kafka_group_name = 'dup_group',
         kafka_format = 'JSONEachRow',
         kafka_keeper_path = '/clickhouse/{database}/kafka_duplicate_topic',
         kafka_replica_name = '{replica}';

SELECT name FROM system.zookeeper
WHERE path = '/clickhouse/' || currentDatabase() || '/kafka_duplicate_topic/topics'
ORDER BY name;

DROP TABLE kafka_duplicate_topic;
