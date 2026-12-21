#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-parallel-replicas
# no-fasttest: needs S3 and Parquet

# Test: `TTL ... EXPORT TO TABLE` writes the parts whose rows have all expired to an object storage table and drops them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

KEY="${CLICKHOUSE_DATABASE}_06211"

expect_error()
{
    echo "$1"
    $CLICKHOUSE_CLIENT -q "$2" 2>&1 | grep -o -m1 "$3"
}

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE IF EXISTS src;
    DROP TABLE IF EXISTS cold;
    DROP TABLE IF EXISTS cold_no_glob;
    DROP TABLE IF EXISTS cold_other_columns;
    DROP TABLE IF EXISTS plain_mt;

    CREATE TABLE cold (ts DateTime, id UInt64, s String)
        ENGINE = S3(s3_conn, filename = '${KEY}/cold/*.parquet', format = Parquet);
    CREATE TABLE cold_no_glob (ts DateTime, id UInt64, s String)
        ENGINE = S3(s3_conn, filename = '${KEY}/no_glob.parquet', format = Parquet);
    CREATE TABLE cold_other_columns (ts DateTime, id UInt64)
        ENGINE = S3(s3_conn, filename = '${KEY}/other/*.parquet', format = Parquet);
    CREATE TABLE plain_mt (ts DateTime, id UInt64, s String) ENGINE = MergeTree ORDER BY ts;
"

# The destination must be valid and the feature enabled.
expect_error "setting is required" \
    "CREATE TABLE src (ts DateTime, id UInt64, s String) ENGINE = MergeTree ORDER BY ts TTL ts + INTERVAL 1 DAY EXPORT TO TABLE cold" \
    "SUPPORT_IS_DISABLED"

SETTINGS="SETTINGS allow_experimental_ttl_export = 1"

expect_error "missing destination" \
    "CREATE TABLE src (ts DateTime, id UInt64, s String) ENGINE = MergeTree ORDER BY ts TTL ts + INTERVAL 1 DAY EXPORT TO TABLE missing $SETTINGS" \
    "BAD_TTL_EXPRESSION"

expect_error "destination is not an object storage table" \
    "CREATE TABLE src (ts DateTime, id UInt64, s String) ENGINE = MergeTree ORDER BY ts TTL ts + INTERVAL 1 DAY EXPORT TO TABLE plain_mt $SETTINGS" \
    "BAD_TTL_EXPRESSION"

expect_error "destination path without a glob" \
    "CREATE TABLE src (ts DateTime, id UInt64, s String) ENGINE = MergeTree ORDER BY ts TTL ts + INTERVAL 1 DAY EXPORT TO TABLE cold_no_glob $SETTINGS" \
    "BAD_TTL_EXPRESSION"

expect_error "destination with other columns" \
    "CREATE TABLE src (ts DateTime, id UInt64, s String) ENGINE = MergeTree ORDER BY ts TTL ts + INTERVAL 1 DAY EXPORT TO TABLE cold_other_columns $SETTINGS" \
    "BAD_TTL_EXPRESSION"

# A destination whose path has a glob is read-only, so users cannot write into the exported files.
expect_error "destination is read-only" \
    "INSERT INTO cold VALUES (now(), 1, 'x')" \
    "DATABASE_ACCESS_DENIED"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src (ts DateTime, id UInt64, s String) ENGINE = MergeTree PARTITION BY toDate(ts) ORDER BY ts
    TTL ts + INTERVAL 1 DAY EXPORT TO TABLE cold $SETTINGS
"

expect_error "alter to a missing destination" \
    "ALTER TABLE src MODIFY TTL ts + INTERVAL 1 DAY EXPORT TO TABLE missing" \
    "BAD_TTL_EXPRESSION"

echo "show create"
$CLICKHOUSE_CLIENT -q "SHOW CREATE TABLE src" | grep -o "TTL.*EXPORT TO TABLE [a-z_]*"

# Two parts of expired rows in different partitions and one part that has not expired.
$CLICKHOUSE_CLIENT -q "INSERT INTO src SELECT now() - INTERVAL 10 DAY, number, 'old1' FROM numbers(3)"
$CLICKHOUSE_CLIENT -q "INSERT INTO src SELECT now() - INTERVAL 9 DAY, number + 100, 'old2' FROM numbers(4)"
$CLICKHOUSE_CLIENT -q "INSERT INTO src SELECT now(), number + 1000, 'new' FROM numbers(5)"

echo "wait for the export"
for _ in $(seq 1 240)
do
    active=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'src' AND active")
    [ "$active" = "1" ] && break
    sleep 0.5
done

echo "rows left in the source"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM src"

echo "rows in the destination"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM cold"

echo "one file per part, named after the part and its hash"
$CLICKHOUSE_CLIENT -q "SELECT count(DISTINCT _file), min(match(_file, '^[0-9]{8}_[0-9]+_[0-9]+_[0-9]+_[0-9A-F]{32}\\\\.parquet$')) FROM cold"

echo "union of source and destination"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM (SELECT id FROM src UNION ALL SELECT id FROM cold)"

echo "export_ttl_info of the part that stays"
$CLICKHOUSE_CLIENT -q "SELECT export_ttl_info.expression, export_ttl_info.max[1] > now() FROM system.parts WHERE database = currentDatabase() AND table = 'src' AND active"

echo "the files are plain Parquet"
$CLICKHOUSE_CLIENT -q "
    SELECT count(), uniqExact(s) FROM s3(s3_conn, filename = '${KEY}/cold/*.parquet', format = Parquet, structure = 'ts DateTime, id UInt64, s String')
"

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE src;
    DROP TABLE cold;
    DROP TABLE cold_no_glob;
    DROP TABLE cold_other_columns;
    DROP TABLE plain_mt;
"
