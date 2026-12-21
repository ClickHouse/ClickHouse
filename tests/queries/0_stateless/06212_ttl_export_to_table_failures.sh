#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-parallel-replicas
# no-fasttest: needs S3 and Parquet

# Test: failure and retry behavior of `TTL ... EXPORT TO TABLE`.
#  - a stale file left by an earlier attempt is overwritten, not appended to;
#  - when the destination fails, the part is kept, and the export succeeds once the destination works again;
#  - a part that has only some expired rows is not exported.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

KEY="${CLICKHOUSE_DATABASE}_06212"
SETTINGS="SETTINGS allow_experimental_ttl_export = 1"

wait_for_no_parts()
{
    for _ in $(seq 1 240)
    do
        active=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '$1' AND active")
        [ "$active" = "0" ] && break
        sleep 0.5
    done
}

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE IF EXISTS src_a;
    DROP TABLE IF EXISTS cold_a;
    DROP TABLE IF EXISTS src_b;
    DROP TABLE IF EXISTS cold_b;
    DROP TABLE IF EXISTS src_d;
    DROP TABLE IF EXISTS cold_d;
"

# 1. A stale file with the name of the part, left by an earlier attempt, is overwritten.
# The part below is named 202001_1_1_0, so the exported file gets that name.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION s3(s3_conn, filename = '${KEY}/a/202001_1_1_0.parquet', format = Parquet, structure = 'ts DateTime, id UInt64, s String')
    SELECT toDateTime('2020-01-15 00:00:00'), 999999 + number, 'stale' FROM numbers(2)
"

$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE cold_a (ts DateTime, id UInt64, s String) ENGINE = S3(s3_conn, filename = '${KEY}/a/*.parquet', format = Parquet);
    CREATE TABLE src_a (ts DateTime, id UInt64, s String) ENGINE = MergeTree PARTITION BY toYYYYMM(ts) ORDER BY ts
        TTL ts + INTERVAL 1 DAY EXPORT TO TABLE cold_a $SETTINGS;
    INSERT INTO src_a SELECT toDateTime('2020-01-15 00:00:00'), number, 'fresh' FROM numbers(3);
"
wait_for_no_parts src_a

echo "stale file is overwritten: rows and ids in the destination"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id), uniqExact(s) FROM cold_a"
echo "rows left in the source"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM src_a"

# 2. The destination table is gone when the export runs: the export fails and the part stays.
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE cold_b (ts DateTime, id UInt64, s String) ENGINE = S3(s3_conn, filename = '${KEY}/b/*.parquet', format = Parquet);
    CREATE TABLE src_b (ts DateTime, id UInt64, s String) ENGINE = MergeTree PARTITION BY toYYYYMM(ts) ORDER BY ts
        TTL ts + INTERVAL 1 DAY EXPORT TO TABLE cold_b $SETTINGS;
    DROP TABLE cold_b;
    INSERT INTO src_b SELECT toDateTime('2020-02-10 00:00:00'), number, 'b' FROM numbers(4);
"

for _ in $(seq 1 240)
do
    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS text_log"
    failed=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.text_log WHERE event_time >= now() - INTERVAL 1 HOUR AND logger_name LIKE concat(currentDatabase(), '.src_b%') AND message LIKE 'Cannot export part%'")
    [ "$failed" != "0" ] && break
    sleep 0.5
done

echo "the export failed at least once"
$CLICKHOUSE_CLIENT -q "SELECT $failed > 0"
echo "the part is kept"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM src_b"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'src_b' AND active"

# The destination works again: the next attempt exports the part.
$CLICKHOUSE_CLIENT -q "CREATE TABLE cold_b (ts DateTime, id UInt64, s String) ENGINE = S3(s3_conn, filename = '${KEY}/b/*.parquet', format = Parquet)"
wait_for_no_parts src_b

echo "after the retry: rows in the destination"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM cold_b"
echo "rows left in the source"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM src_b"

# 3. A part with some rows that have not expired is not exported. One insert makes one part.
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE cold_d (ts DateTime, id UInt64, s String) ENGINE = S3(s3_conn, filename = '${KEY}/d/*.parquet', format = Parquet);
    CREATE TABLE src_d (ts DateTime, id UInt64, s String) ENGINE = MergeTree PARTITION BY tuple() ORDER BY ts
        TTL ts + INTERVAL 1 DAY EXPORT TO TABLE cold_d $SETTINGS;
    INSERT INTO src_d SELECT if(number < 2, toDateTime('2020-03-01 00:00:00'), now()), number, 'd' FROM numbers(4) SETTINGS max_insert_threads = 1;
"
# Give the background job several chances to run (the table above exported within these cycles).
sleep 5
echo "mixed part: rows left in the source and parts"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM src_d"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'src_d' AND active"

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE src_a;
    DROP TABLE cold_a;
    DROP TABLE src_b;
    DROP TABLE cold_b;
    DROP TABLE src_d;
    DROP TABLE cold_d;
"
