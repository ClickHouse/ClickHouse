#!/usr/bin/env bash
# A `TimeSeries` table knows its inner target tables by their UUIDs, so an inner table stays its target after it is
# renamed, exchanged with another table or moved to another database. `TRUNCATE` of such a table must clear the
# deduplication caches of the `TimeSeries` table like `TRUNCATE` of any other target: otherwise a time series
# inserted again gets its samples but not its tags, and is not visible until the entry of the cache expires.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Tables have UUIDs in an `Atomic` database, whatever the database of the test is.
db="$CLICKHOUSE_DATABASE_1"
other_db="${CLICKHOUSE_DATABASE}_2"

$CLICKHOUSE_CLIENT --multiline -q "
    DROP DATABASE IF EXISTS $db;
    DROP DATABASE IF EXISTS $other_db;
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE DATABASE $other_db ENGINE = Atomic;

    SET allow_experimental_time_series_table = 1;
    CREATE TABLE $db.ts ENGINE = TimeSeries;
    -- All the samples are in one bucket of the tags table (a day in UTC): the bucket is a part of the key of the cache.
    INSERT INTO $db.ts (metric_name, tags, samples) VALUES ('m', map('env', 'a'), [(toDateTime64('2100-01-01 12:00:00', 3, 'UTC'), 1.)]);
"

inner_tags=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = '$CLICKHOUSE_DATABASE_1' AND name LIKE '.inner_id.tags.%'")

$CLICKHOUSE_CLIENT --multiline -q "
    SELECT 'renamed, truncated by its name';
    RENAME TABLE $db.\`$inner_tags\` TO $db.renamed_tags;
    TRUNCATE TABLE $db.renamed_tags;
    INSERT INTO $db.ts (metric_name, tags, samples) VALUES ('m', map('env', 'a'), [(toDateTime64('2100-01-01 12:00:01', 3, 'UTC'), 2.)]);
    SELECT count() FROM $db.renamed_tags;
    SELECT metric_name FROM $db.ts;

    SELECT 'renamed, selected by the filter';
    TRUNCATE TABLES FROM $db LIKE 'renamed_tags';
    INSERT INTO $db.ts (metric_name, tags, samples) VALUES ('m', map('env', 'a'), [(toDateTime64('2100-01-01 12:00:02', 3, 'UTC'), 3.)]);
    SELECT count() FROM $db.renamed_tags;

    SELECT 'exchanged with another table';
    CREATE TABLE $db.exchanged_tags AS $db.renamed_tags;
    EXCHANGE TABLES $db.renamed_tags AND $db.exchanged_tags;
    SELECT count() FROM $db.exchanged_tags;
    TRUNCATE TABLE $db.exchanged_tags;
    INSERT INTO $db.ts (metric_name, tags, samples) VALUES ('m', map('env', 'a'), [(toDateTime64('2100-01-01 12:00:03', 3, 'UTC'), 4.)]);
    SELECT count() FROM $db.exchanged_tags;

    SELECT 'moved to another database';
    RENAME TABLE $db.exchanged_tags TO $other_db.moved_tags;
    TRUNCATE ALL TABLES FROM $other_db;
    INSERT INTO $db.ts (metric_name, tags, samples) VALUES ('m', map('env', 'a'), [(toDateTime64('2100-01-01 12:00:04', 3, 'UTC'), 5.)]);
    SELECT count() FROM $other_db.moved_tags;
    SELECT metric_name FROM $db.ts;

    DROP DATABASE $db;
    DROP DATABASE $other_db;
"
