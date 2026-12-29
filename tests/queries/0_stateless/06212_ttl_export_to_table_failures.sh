#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-parallel-replicas, no-parallel
# no-fasttest: needs S3 and Parquet
# no-parallel: uses failpoints that stop all mutations or exports of the server

# Test: failure, retry and safety behavior of `TTL ... EXPORT TO TABLE`.
#  - a stale file left by an earlier attempt is overwritten, not appended to;
#  - when the destination fails, the part is kept, and the export succeeds once the destination works again;
#  - a part that has only some expired rows is not exported;
#  - parts with the same name but different data (two tables, one destination) do not overwrite each other;
#  - a mutation that is not applied to the part yet is not lost by the export.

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
    DROP TABLE IF EXISTS src_x;
    DROP TABLE IF EXISTS src_y;
    DROP TABLE IF EXISTS cold_xy;
    DROP TABLE IF EXISTS src_m;
    DROP TABLE IF EXISTS cold_m;
    DROP TABLE IF EXISTS src_r;
    DROP TABLE IF EXISTS cold_r;
    DROP TABLE IF EXISTS src_c;
    DROP TABLE IF EXISTS cold_c;
"

# 1. A stale file with the key of the part, left by an earlier attempt, is overwritten.
# The key is the name of the part and the hash of its files. Moves are stopped to learn the hash before the export starts.
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE cold_a (ts DateTime, id UInt64, s String) ENGINE = S3(s3_conn, filename = '${KEY}/a/*.parquet', format = Parquet);
    CREATE TABLE src_a (ts DateTime, id UInt64, s String) ENGINE = MergeTree PARTITION BY toYYYYMM(ts) ORDER BY ts
        TTL ts + INTERVAL 1 DAY EXPORT TO TABLE cold_a $SETTINGS;
    SYSTEM STOP MOVES src_a;
    INSERT INTO src_a SELECT toDateTime('2020-01-15 00:00:00'), number, 'fresh' FROM numbers(3);
"
hash=$($CLICKHOUSE_CLIENT -q "SELECT upper(hash_of_all_files) FROM system.parts WHERE database = currentDatabase() AND table = 'src_a' AND active")
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION s3(s3_conn, filename = '${KEY}/a/202001_1_1_0_${hash}.parquet', format = Parquet, structure = 'ts DateTime, id UInt64, s String')
    SELECT toDateTime('2020-01-15 00:00:00'), 999999 + number, 'stale' FROM numbers(2)
"
$CLICKHOUSE_CLIENT -q "SYSTEM START MOVES src_a"
wait_for_no_parts src_a

echo "stale file is overwritten: rows, ids, files and name in the destination"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id), uniqExact(s), uniqExact(_file), min(_file = '202001_1_1_0_${hash}.parquet') FROM cold_a"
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

failed=0
for _ in $(seq 1 240)
do
    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS text_log"
    failed=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.text_log WHERE event_time >= now() - INTERVAL 1 HOUR AND logger_name LIKE concat(currentDatabase(), '.src_b%') AND message LIKE 'Cannot export part%'")
    [ "${failed:-0}" != "0" ] && break
    sleep 0.5
done

echo "the export failed at least once"
$CLICKHOUSE_CLIENT -q "SELECT ${failed:-0} > 0"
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

# 3. A part with some rows that have not expired is not exported. The partitions are 'id < 100' and 'id >= 100'.
# Parts are looked at in the order of their partitions, so the mixed part is passed over before the expired part is taken.
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE cold_d (ts DateTime, id UInt64, s String) ENGINE = S3(s3_conn, filename = '${KEY}/d/*.parquet', format = Parquet);
    CREATE TABLE src_d (ts DateTime, id UInt64, s String) ENGINE = MergeTree PARTITION BY id >= 100 ORDER BY ts
        TTL ts + INTERVAL 1 DAY EXPORT TO TABLE cold_d $SETTINGS;
    INSERT INTO src_d SELECT if(number < 2, toDateTime('2020-03-01 00:00:00'), now()), number, 'mixed' FROM numbers(4);
    INSERT INTO src_d SELECT toDateTime('2020-03-01 00:00:00'), 100 + number, 'expired' FROM numbers(2);
"
for _ in $(seq 1 240)
do
    exported=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM cold_d")
    [ "${exported:-0}" != "0" ] && break
    sleep 0.5
done
wait_for_no_parts_with_id()
{
    for _ in $(seq 1 240)
    do
        left=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM src_d WHERE id >= 100")
        [ "$left" = "0" ] && break
        sleep 0.5
    done
}
wait_for_no_parts_with_id

echo "expired part is exported, mixed part stays: rows in the destination, rows and parts left in the source"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM cold_d"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM src_d"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'src_d' AND active"

# The part that stays is really a mixed one: some of its rows have expired, some have not. It is not exported because of that.
echo "the part that stays has expired and unexpired rows"
$CLICKHOUSE_CLIENT -q "SELECT export_ttl_info.min[1] < now() AND export_ttl_info.max[1] > now(), rows FROM system.parts WHERE database = currentDatabase() AND table = 'src_d' AND active"

# 4. Parts with the same name and different data, from two tables with one destination, do not overwrite each other.
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE cold_xy (ts DateTime, id UInt64, s String) ENGINE = S3(s3_conn, filename = '${KEY}/xy/*.parquet', format = Parquet);
    CREATE TABLE src_x (ts DateTime, id UInt64, s String) ENGINE = MergeTree PARTITION BY toYYYYMM(ts) ORDER BY ts
        TTL ts + INTERVAL 1 DAY EXPORT TO TABLE cold_xy $SETTINGS;
    CREATE TABLE src_y (ts DateTime, id UInt64, s String) ENGINE = MergeTree PARTITION BY toYYYYMM(ts) ORDER BY ts
        TTL ts + INTERVAL 1 DAY EXPORT TO TABLE cold_xy $SETTINGS;
    INSERT INTO src_x SELECT toDateTime('2021-05-05 00:00:00'), number, 'x' FROM numbers(3);
    INSERT INTO src_y SELECT toDateTime('2021-05-05 00:00:00'), 1000 + number, 'y' FROM numbers(4);
"
wait_for_no_parts src_x
wait_for_no_parts src_y

echo "same part name in two tables: files, rows and ids in the shared destination"
$CLICKHOUSE_CLIENT -q "SELECT uniqExact(_file), count(), sum(id), uniqExact(s) FROM cold_xy"
echo "the part name is the same in both"
$CLICKHOUSE_CLIENT -q "SELECT uniqExact(substring(_file, 1, 12)), min(startsWith(_file, '202105_1_1_0_')) FROM cold_xy"

# 5. A DELETE that is not applied to the part yet is not lost by the export. A failpoint keeps the mutation waiting
# (there are no free threads for it), and the export is held until the mutation exists.
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE cold_m (ts DateTime, id UInt64, s String) ENGINE = S3(s3_conn, filename = '${KEY}/m/*.parquet', format = Parquet);
    CREATE TABLE src_m (ts DateTime, id UInt64, s String) ENGINE = MergeTree PARTITION BY toYYYYMM(ts) ORDER BY ts
        TTL ts + INTERVAL 1 DAY EXPORT TO TABLE cold_m $SETTINGS;
    SYSTEM ENABLE FAILPOINT mt_select_parts_to_mutate_no_free_threads;
    SYSTEM STOP MOVES src_m;
    INSERT INTO src_m SELECT toDateTime('2022-06-06 00:00:00'), number, 'm' FROM numbers(6);
    ALTER TABLE src_m DELETE WHERE id < 2 SETTINGS mutations_sync = 0;
"
echo "the mutation is still waiting"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'src_m' AND NOT is_done"
$CLICKHOUSE_CLIENT -q "SYSTEM START MOVES src_m"
wait_for_no_parts src_m
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT mt_select_parts_to_mutate_no_free_threads"

echo "deleted rows are not in the destination: rows and ids"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id), min(id) FROM cold_m"

# 6. A part that always fails does not stop the others. The export of the parts of partition 0 (ids < 100) fails by a
# failpoint, and the part of partition 1 (ids >= 100) is exported. The failing part is tried again later with a delay.
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE cold_r (ts DateTime, id UInt64, s String) ENGINE = S3(s3_conn, filename = '${KEY}/r/*.parquet', format = Parquet);
    CREATE TABLE src_r (ts DateTime, id UInt64, s String) ENGINE = MergeTree PARTITION BY id >= 100 ORDER BY ts
        TTL ts + INTERVAL 1 DAY EXPORT TO TABLE cold_r $SETTINGS;
    SYSTEM ENABLE FAILPOINT mt_ttl_export_fail_partition_0;
    SYSTEM STOP MOVES src_r;
    INSERT INTO src_r SELECT toDateTime('2020-04-01 00:00:00'), number, 'failing' FROM numbers(3);
    INSERT INTO src_r SELECT toDateTime('2020-04-01 00:00:00'), 100 + number, 'fine' FROM numbers(3);
    SYSTEM START MOVES src_r;
"
for _ in $(seq 1 240)
do
    exported=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM cold_r")
    [ "${exported:-0}" != "0" ] && break
    sleep 0.5
done
failed=0
for _ in $(seq 1 240)
do
    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS text_log"
    failed=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.text_log WHERE event_time >= now() - INTERVAL 1 HOUR AND logger_name LIKE concat(currentDatabase(), '.src_r%') AND message LIKE '%Injected failure of the export%'")
    [ "${failed:-0}" != "0" ] && break
    sleep 0.5
done

echo "the part that fails is first in order, the other part is exported anyway: rows in the destination, parts left, failure logged"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM cold_r"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'src_r' AND active"
$CLICKHOUSE_CLIENT -q "SELECT ${failed:-0} > 0"

$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT mt_ttl_export_fail_partition_0"
wait_for_no_parts src_r
echo "when it stops failing, the part is exported too"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM cold_r"

# 7. An ALTER that does not change the export rules is allowed, also when the destination is gone.
echo "alter of something else: with the destination, without it, and the setting off"
$CLICKHOUSE_CLIENT -q "ALTER TABLE src_a ADD COLUMN extra UInt8" && echo ok
$CLICKHOUSE_CLIENT -q "DROP TABLE cold_a"
$CLICKHOUSE_CLIENT -q "ALTER TABLE src_a ADD COLUMN extra2 UInt8" && echo ok
$CLICKHOUSE_CLIENT -q "ALTER TABLE src_a MODIFY SETTING allow_experimental_ttl_export = 0" && echo ok

# 8. The check of expression names that are also column names covers the export rule: the result of the TTL expression
# `d + toIntervalDay(1)` is also the name of a column. The destination has the same columns, so this is the only problem.
COLLIDING_COLUMNS="d DateTime, k UInt8, \`d + toIntervalDay(1)\` DateTime"
$CLICKHOUSE_CLIENT -q "CREATE TABLE cold_c ($COLLIDING_COLUMNS) ENGINE = S3(s3_conn, filename = '${KEY}/c/*.parquet', format = Parquet)"
echo "column named like the TTL expression"
$CLICKHOUSE_CLIENT --allow_suspicious_ttl_expressions=0 -q "CREATE TABLE src_c ($COLLIDING_COLUMNS) ENGINE = MergeTree ORDER BY k TTL d + INTERVAL 1 DAY EXPORT TO TABLE cold_c $SETTINGS" 2>&1 | grep -o -m1 "has a part with the same name as the column"
echo "allowed with allow_suspicious_ttl_expressions"
$CLICKHOUSE_CLIENT --allow_suspicious_ttl_expressions=1 -q "CREATE TABLE src_c ($COLLIDING_COLUMNS) ENGINE = MergeTree ORDER BY k TTL d + INTERVAL 1 DAY EXPORT TO TABLE cold_c $SETTINGS" && echo ok

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE src_a;
    DROP TABLE IF EXISTS cold_a;
    DROP TABLE src_b;
    DROP TABLE cold_b;
    DROP TABLE src_d;
    DROP TABLE cold_d;
    DROP TABLE src_x;
    DROP TABLE src_y;
    DROP TABLE cold_xy;
    DROP TABLE src_m;
    DROP TABLE cold_m;
    DROP TABLE src_r;
    DROP TABLE cold_r;
    DROP TABLE src_c;
    DROP TABLE cold_c;
"
