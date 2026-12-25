#!/usr/bin/env bash
# The identifiers of the time series are calculated with the `DEFAULT` expression of the column `id` of the inner tags table
# of a `TimeSeries` table, so an `ALTER` which changes or removes this expression is refused.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Tables have UUIDs in an `Atomic` database, whatever the database of the test is.
db="$CLICKHOUSE_DATABASE_1"
ordinary_db="$CLICKHOUSE_DATABASE_2"

function query()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&allow_experimental_time_series_table=1&allow_deprecated_database_ordinary=1" --data-binary "$1"
}

# inner_tags <database>: the name of the only inner tags table of the database
function inner_tags()
{
    query "SELECT name FROM system.tables WHERE database = '$1' AND match(name, '^\\\\.inner(_id)?\\\\.tags\\\\.')"
}

function id_default()
{
    query "SELECT default_kind, default_expression FROM system.columns WHERE database = '$1' AND table = '$2' AND name = 'id'"
}

# alter <database> <table> <commands> [<alias>]: runs the `ALTER` on the table or on its alias,
# and prints its result and whether `id` of the table has the same `DEFAULT` after it.
function alter()
{
    local before after error
    before=$(id_default "$1" "$2")
    error=$(query "ALTER TABLE $1.\`${4:-$2}\` $3")
    after=$(id_default "$1" "$2")

    local result="$error"
    if [[ -z "$error" ]]; then
        result="accepted"
    # The engine of the table refuses to alter a column of the sorting key with the same error code.
    elif [[ "$error" == *"of the inner tags table of a TimeSeries table"*"(ALTER_OF_COLUMN_IS_FORBIDDEN)"* ]]; then
        result="refused"
    fi

    local change="changed"
    if [[ "$before" == "$after" ]]; then
        change="same"
    fi
    echo "$3: $result, $change"
}

query "DROP DATABASE IF EXISTS $db"
query "DROP DATABASE IF EXISTS $ordinary_db"
query "CREATE DATABASE $db ENGINE = Atomic"
query "CREATE DATABASE $ordinary_db ENGINE = Ordinary"

echo "-- the DEFAULT is changed or removed"
query "CREATE TABLE $db.ts ENGINE = TimeSeries TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(tags))"
tags=$(inner_tags "$db")
alter "$db" "$tags" "MODIFY COLUMN id DEFAULT cityHash64(tags)"
alter "$db" "$tags" "MODIFY COLUMN id UInt64 DEFAULT cityHash64(tags)"
alter "$db" "$tags" "MODIFY COLUMN id REMOVE DEFAULT"
alter "$db" "$tags" "MODIFY COLUMN id UInt64 MATERIALIZED cityHash64(tags)"
alter "$db" "$tags" "MODIFY COLUMN id UInt64 MATERIALIZED sipHash64(tags)"
alter "$db" "$tags" "RENAME COLUMN tags TO labels"
alter "$db" "$tags" "ADD COLUMN x UInt8, MODIFY COLUMN id DEFAULT cityHash64(tags)"

echo "-- the DEFAULT stays"
alter "$db" "$tags" "MODIFY COLUMN id CODEC(ZSTD(3))"
alter "$db" "$tags" "COMMENT COLUMN id 'The identifier'"
alter "$db" "$tags" "MODIFY COLUMN id UInt64"
alter "$db" "$tags" "MODIFY COLUMN id UInt64 DEFAULT sipHash64(tags)"
alter "$db" "$tags" "MODIFY COLUMN IF EXISTS no_such_column DEFAULT 1"
alter "$db" "$tags" "ADD COLUMN extra UInt8"
alter "$db" "$tags" "RENAME COLUMN extra TO renamed_extra"

echo "-- through an alias"
query "CREATE TABLE $db.tags_alias ENGINE = Alias('$db', '$tags')"
alter "$db" "$tags" "MODIFY COLUMN id DEFAULT cityHash64(tags)" tags_alias
alter "$db" "$tags" "MODIFY COLUMN id CODEC(ZSTD(1))" tags_alias
query "DROP TABLE $db.tags_alias"

echo "-- the inner table is renamed"
query "RENAME TABLE $db.\`$tags\` TO $db.renamed_tags"
alter "$db" renamed_tags "MODIFY COLUMN id DEFAULT cityHash64(tags)"
query "DROP TABLE $db.ts SYNC"

echo "-- id is not in the sorting key"
query "CREATE TABLE $db.ts ENGINE = TimeSeries TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(tags)) TAGS INNER ENGINE = MergeTree ORDER BY metric_name"
tags=$(inner_tags "$db")
alter "$db" "$tags" "MODIFY COLUMN id UInt64 ALIAS cityHash64(tags)"
alter "$db" "$tags" "MODIFY COLUMN id UInt64 EPHEMERAL"
alter "$db" "$tags" "RENAME COLUMN id TO identifier"
alter "$db" "$tags" "CLEAR COLUMN id"
alter "$db" "$tags" "DROP COLUMN id"
query "DROP TABLE $db.ts SYNC"

echo "-- the generated DEFAULT"
query "CREATE TABLE $db.ts ENGINE = TimeSeries"
tags=$(inner_tags "$db")
generated=$(query "SELECT type || ' DEFAULT ' || default_expression FROM system.columns WHERE database = '$db' AND table = '$tags' AND name = 'id' FORMAT TSVRaw")
result=$(alter "$db" "$tags" "MODIFY COLUMN id $generated")
echo "${result/"$generated"/<generated type and DEFAULT>}"
alter "$db" "$tags" "MODIFY COLUMN id REMOVE DEFAULT"
query "DROP TABLE $db.ts SYNC"

echo "-- a database without UUIDs"
query "CREATE TABLE $ordinary_db.ts ENGINE = TimeSeries TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(tags))"
tags=$(inner_tags "$ordinary_db")
alter "$ordinary_db" "$tags" "MODIFY COLUMN id DEFAULT cityHash64(tags)"
alter "$ordinary_db" "$tags" "MODIFY COLUMN id CODEC(ZSTD(3))"

echo "-- an ordinary table"
query "CREATE TABLE $db.ordinary (id UInt64 DEFAULT sipHash64(tags), tags Map(String, String)) ENGINE = MergeTree ORDER BY tuple()"
alter "$db" ordinary "MODIFY COLUMN id DEFAULT cityHash64(tags)"
alter "$db" ordinary "MODIFY COLUMN id REMOVE DEFAULT"

echo "-- an external tags table"
query "CREATE TABLE $db.external_tags (id UInt64 DEFAULT sipHash64(tags), metric_name LowCardinality(String), tags Map(LowCardinality(String), String)) ENGINE = ReplacingMergeTree ORDER BY (metric_name, id)"
query "CREATE TABLE $db.ts_external ENGINE = TimeSeries SETTINGS version = 9 TAGS $db.external_tags"
alter "$db" external_tags "MODIFY COLUMN id DEFAULT cityHash64(tags)"

echo "-- the setting id_generator of an earlier version"
query "ALTER TABLE $db.ts_external MODIFY SETTING id_generator = 'sipHash64(tags)'"
query "SELECT extract(create_table_query, 'id_generator = \'[^\']*\'') FROM system.tables WHERE database = '$db' AND name = 'ts_external' FORMAT TSVRaw"

query "DROP DATABASE $db"
query "DROP DATABASE $ordinary_db"
