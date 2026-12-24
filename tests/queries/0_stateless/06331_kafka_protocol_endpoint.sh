#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree
# The `Kafka` table engine writes to the Kafka protocol endpoint of the same server and reads from it, see `config.d/kafka_protocol.xml`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

topic="$CLICKHOUSE_DATABASE"
user="user_$CLICKHOUSE_DATABASE"

function engine()
{
    echo "ENGINE = Kafka SETTINGS kafka_broker_list = '127.0.0.1:9192', kafka_topic_list = '$topic', kafka_group_name = '$topic', kafka_format = 'JSONEachRow',
        kafka_security_protocol = 'sasl_plaintext', kafka_sasl_mechanism = 'PLAIN', kafka_sasl_username = '$user', kafka_sasl_password = '$1'"
}

$CLICKHOUSE_CLIENT --queries-file "$CUR_DIR"/helpers/kafka_protocol.sql
$CLICKHOUSE_CLIENT -m -q "
DROP USER IF EXISTS $user;
CREATE USER $user IDENTIFIED BY 'secret';
GRANT SELECT, INSERT ON kafka_protocol.log TO $user;

CREATE TABLE queue (id UInt64, text String) $(engine secret);
CREATE TABLE received (id UInt64, text String, partition UInt64, offset UInt64) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW receive TO received AS SELECT id, text, _partition AS partition, _offset AS offset FROM queue;
"

echo 'from a client and from SQL'
$CLICKHOUSE_CLIENT -m -q "
INSERT INTO queue SELECT number, 'client' FROM numbers(1000);
INSERT INTO kafka_protocol.log (topic, partition_id, value) SELECT '$topic', number % 4, toJSONString(map('id', toString(number), 'text', 'sql')) FROM numbers(1000, 1000);
"
for codec in gzip snappy lz4 zstd; do
    echo "CREATE TABLE $codec (id UInt64, text String) $(engine secret), kafka_compression_codec = '$codec';
        INSERT INTO $codec SELECT number, '$codec' FROM numbers(1000);
        DROP TABLE $codec;"
done | $CLICKHOUSE_CLIENT -m
for _ in {1..600}; do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM received")" -ge 6000 ] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -m -q "
SELECT text, count(), uniqExact(id), min(id), max(id) FROM received GROUP BY text ORDER BY text;
SELECT 'every offset once', count() = uniqExact(partition, offset) FROM received;
SELECT 'the same records in the table', count() FROM received AS r INNER JOIN (SELECT * FROM kafka_protocol.log WHERE topic = '$topic') AS l
    ON r.id = JSONExtract(assumeNotNull(l.value), 'id', 'UInt64') AND r.text = JSONExtractString(assumeNotNull(l.value), 'text') WHERE r.partition = l.partition_id AND r.offset % 1048576 = l.ordinal;
"

echo 'a wrong password'
$CLICKHOUSE_CLIENT -m -q "
CREATE TABLE intruder (id UInt64, text String) $(engine wrong);
"
$CLICKHOUSE_CLIENT -q "INSERT INTO intruder VALUES (5000, 'intruder')" 2>&1 | grep -o -m1 'Authentication failed'
$CLICKHOUSE_CLIENT -q "
SELECT count() FROM kafka_protocol.log WHERE topic = '$topic' AND value LIKE '%intruder%';
"

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE intruder;
DROP TABLE receive;
DROP TABLE queue;
DROP TABLE received;
DROP USER $user;
"
