#!/usr/bin/env bash
# The identifiers of the time series of a `TimeSeries` table are calculated from the labels with the `DEFAULT` expression
# of the column `id` of the inner tags table, or with the setting `id_generator` in earlier versions.
# So the statements which change this expression, or the stored identifiers and labels, are refused.
#
# A statement takes about half a second in the flaky check, which runs with `ThreadFuzzer`.
# So the sections share tables, and nothing is dropped before the end.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Tables have UUIDs in an `Atomic` database, whatever the database of the test is.
db="$CLICKHOUSE_DATABASE_1"
ordinary_db="$CLICKHOUSE_DATABASE_2"

function query()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&allow_experimental_time_series_table=1&allow_deprecated_database_ordinary=1&mutations_sync=2&alter_update_mode=heavy&ignore_drop_queries_probability=0" --data-binary "$1"
}

# inner_tags <table>: the name of the inner tags table of a `TimeSeries` table of $db
function inner_tags()
{
    query "SELECT '.inner_id.tags.' || toString(uuid) FROM system.tables WHERE database = '$db' AND name = '$1'"
}

# show_id <database> <table>: the `DEFAULT`, the codec and the comment of the column `id`
function show_id()
{
    echo "id: $(query "SELECT default_kind, default_expression, compression_codec, comment FROM system.columns WHERE database = '$1' AND table = '$2' AND name = 'id' FORMAT CSV")"
}

# result_of <query>
function result_of()
{
    local error
    error=$(query "$1")
    if [[ -z "$error" ]]; then
        echo "accepted"
    # The engine of the table refuses to change a column of the sorting key with the same error codes.
    elif [[ "$error" == *"of the inner tags table of a TimeSeries table"*"(ALTER_OF_COLUMN_IS_FORBIDDEN)"* \
        || "$error" == *"of the inner tags table of a TimeSeries table"*"(CANNOT_UPDATE_COLUMN)"* \
        || "$error" == *"Setting 'id_generator' of storage TimeSeries cannot be changed"*"(NOT_IMPLEMENTED)"* ]]; then
        echo "refused"
    else
        echo "$error"
    fi
}

# alter <database> <table> <commands>: runs the `ALTER` and prints its result.
function alter()
{
    echo "$3: $(result_of "ALTER TABLE $1.\`$2\` $3")"
}

# update <database> <table> <assignments>: runs the statement `UPDATE` and prints its result.
function update()
{
    echo "UPDATE ... SET $3: $(result_of "UPDATE $1.\`$2\` SET $3 WHERE 1")"
}

query "DROP DATABASE IF EXISTS $db"
query "DROP DATABASE IF EXISTS $ordinary_db"
query "CREATE DATABASE $db ENGINE = Atomic"
query "CREATE DATABASE $ordinary_db ENGINE = Ordinary"

echo "-- the DEFAULT is changed or removed"
query "CREATE TABLE $db.ts ENGINE = TimeSeries SETTINGS tags_to_columns = {'b': 'b'} TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(tags))"
query "INSERT INTO $db.ts (metric_name, tags, samples) SELECT 'm', map('__name__', 'm', 'a', '1', 'b', '2'), [(toDateTime64('2026-01-01 00:00:00', 3, 'UTC'), 1.)]"
tags=$(inner_tags ts)
alter "$db" "$tags" "MODIFY COLUMN id DEFAULT cityHash64(tags)"
alter "$db" "$tags" "MODIFY COLUMN id UInt64 DEFAULT cityHash64(tags)"
alter "$db" "$tags" "MODIFY COLUMN id REMOVE DEFAULT"
alter "$db" "$tags" "MODIFY COLUMN id UInt64 MATERIALIZED cityHash64(tags)"
alter "$db" "$tags" "MODIFY COLUMN id UInt64 MATERIALIZED sipHash64(tags)"
alter "$db" "$tags" "RENAME COLUMN tags TO labels"
alter "$db" "$tags" "ADD COLUMN x UInt8, MODIFY COLUMN id DEFAULT cityHash64(tags)"
show_id "$db" "$tags"

echo "-- the DEFAULT stays"
alter "$db" "$tags" "MODIFY COLUMN id UInt64 DEFAULT sipHash64(tags)"
alter "$db" "$tags" "MODIFY COLUMN id CODEC(ZSTD(3))"
alter "$db" "$tags" "COMMENT COLUMN id 'The identifier'"
alter "$db" "$tags" "MODIFY COLUMN id UInt64"
alter "$db" "$tags" "MODIFY COLUMN IF EXISTS no_such_column DEFAULT 1"
alter "$db" "$tags" "ADD COLUMN new_column UInt8"
alter "$db" "$tags" "RENAME COLUMN new_column TO extra"
show_id "$db" "$tags"

echo "-- the labels"
alter "$db" "$tags" "UPDATE tags = map() WHERE 1"
alter "$db" "$tags" "UPDATE b = '3' WHERE 1"
alter "$db" "$tags" "UPDATE extra = 1, tags = map() WHERE 1"
alter "$db" "$tags" "CLEAR COLUMN tags"
alter "$db" "$tags" "CLEAR COLUMN b"
alter "$db" "$tags" "CLEAR COLUMN b IN PARTITION ID '202601'"
alter "$db" "$tags" "DROP COLUMN b, ADD COLUMN b String"
alter "$db" "$tags" "RENAME COLUMN b TO c"
alter "$db" "$tags" "MODIFY COLUMN b FixedString(16)"
alter "$db" "$tags" "MODIFY COLUMN b LowCardinality(Nullable(String))"
alter "$db" "$tags" "UPDATE extra = 1 WHERE 1"
query "SELECT id = sipHash64(tags), metric_name, tags, b, extra FROM $db.\`$tags\`"
alter "$db" "$tags" "CLEAR COLUMN extra"
alter "$db" "$tags" "DROP COLUMN extra"
alter "$db" "$tags" "DELETE WHERE 0"
alter "$db" "$tags" "MODIFY COLUMN b LowCardinality(String)"
alter "$db" "$tags" "MODIFY COLUMN tags Map(String, String)"

echo "-- through an alias"
query "CREATE TABLE $db.tags_alias ENGINE = Alias('$db', '$tags')"
alter "$db" tags_alias "MODIFY COLUMN id DEFAULT cityHash64(tags)"
alter "$db" tags_alias "MODIFY COLUMN id CODEC(ZSTD(1))"
alter "$db" tags_alias "UPDATE tags = map() WHERE 1"
show_id "$db" "$tags"

echo "-- the inner table is renamed"
query "RENAME TABLE $db.\`$tags\` TO $db.renamed_tags"
alter "$db" renamed_tags "MODIFY COLUMN id DEFAULT cityHash64(tags)"
alter "$db" renamed_tags "UPDATE tags = map() WHERE 1"
show_id "$db" renamed_tags

echo "-- id is not in the sorting key"
query "CREATE TABLE $db.ts_no_id_in_key ENGINE = TimeSeries TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(tags)) TAGS INNER ENGINE = MergeTree ORDER BY metric_name"
tags=$(inner_tags ts_no_id_in_key)
alter "$db" "$tags" "MODIFY COLUMN id UInt64 ALIAS cityHash64(tags)"
alter "$db" "$tags" "MODIFY COLUMN id UInt64 EPHEMERAL"
alter "$db" "$tags" "RENAME COLUMN id TO identifier"
alter "$db" "$tags" "CLEAR COLUMN id"
alter "$db" "$tags" "DROP COLUMN id"
alter "$db" "$tags" "UPDATE id = 1 WHERE 1"
alter "$db" "$tags" "MATERIALIZE COLUMN id"
alter "$db" "$tags" "MODIFY COLUMN id UInt32"
alter "$db" "$tags" "MODIFY COLUMN id UInt32 DEFAULT sipHash64(tags)"
show_id "$db" "$tags"
# The engine refuses to change the type of a column with an index.
alter "$db" "$tags" "DROP INDEX tags_idx"
alter "$db" "$tags" "MODIFY COLUMN tags Map(LowCardinality(String), FixedString(16))"

echo "-- the generated DEFAULT"
query "CREATE TABLE $db.ts_group ENGINE = TimeSeries SETTINGS tags_to_columns = {'b': 'labels.b'}"
query "INSERT INTO $db.ts_group (metric_name, tags, samples) SELECT 'm', map('b', '2'), [(toDateTime64('2026-01-01 00:00:00', 3, 'UTC'), 1.)]"
tags=$(inner_tags ts_group)
generated=$(query "SELECT type || ' DEFAULT ' || default_expression FROM system.columns WHERE database = '$db' AND table = '$tags' AND name = 'id' FORMAT TSVRaw")
result=$(alter "$db" "$tags" "MODIFY COLUMN id $generated")
echo "${result/"$generated"/<generated type and DEFAULT>}"
alter "$db" "$tags" "MODIFY COLUMN id REMOVE DEFAULT"

echo "-- the column of a label is in a group"
alter "$db" "$tags" "CLEAR COLUMN labels"
alter "$db" "$tags" "DROP COLUMN labels"
alter "$db" "$tags" "DROP COLUMN IF EXISTS labels"
query "CREATE TABLE $db.group_alias ENGINE = Alias('$db', '$tags')"
alter "$db" group_alias "CLEAR COLUMN labels"
alter "$db" group_alias "DROP COLUMN labels"
# The columns of the group are not adjacent.
alter "$db" "$tags" "ADD COLUMN \`labels.x\` UInt8 FIRST, ADD COLUMN \`other.x\` UInt8"
alter "$db" "$tags" "DROP COLUMN labels"
alter "$db" "$tags" "CLEAR COLUMN other"
alter "$db" "$tags" "DROP COLUMN other"
# There is also a column with the name of the group.
alter "$db" "$tags" "ADD COLUMN new_column String"
alter "$db" "$tags" "RENAME COLUMN new_column TO labels"
alter "$db" "$tags" "CLEAR COLUMN labels"
alter "$db" "$tags" "DROP COLUMN labels"
query "SELECT \`labels.b\` FROM $db.\`$tags\`"

echo "-- share_nested_offsets = 0: there are no groups"
query "CREATE TABLE $db.ts_no_groups ENGINE = TimeSeries SETTINGS tags_to_columns = {'b': 'labels.b'} TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(tags), labels String) TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, bucket, id) SETTINGS share_nested_offsets = 0"
query "INSERT INTO $db.ts_no_groups (metric_name, tags, samples) SELECT 'm', map('b', '2'), [(toDateTime64('2026-01-01 00:00:00', 3, 'UTC'), 1.)]"
tags=$(inner_tags ts_no_groups)
alter "$db" "$tags" "CLEAR COLUMN labels"
alter "$db" "$tags" "DROP COLUMN labels"
query "SELECT \`labels.b\` FROM $db.\`$tags\`"

echo "-- a label is calculated from another column"
query "CREATE TABLE $db.ts_materialized ENGINE = TimeSeries SETTINGS tags_to_columns = {'b': 'b'} TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(b, tags), extra String, other UInt8, b String MATERIALIZED extra) TAGS INNER ENGINE = MergeTree ORDER BY (metric_name, bucket, id) SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1"
tags=$(inner_tags ts_materialized)
alter "$db" "$tags" "UPDATE extra = 'z' WHERE 1"
alter "$db" "$tags" "CLEAR COLUMN extra"
alter "$db" "$tags" "UPDATE other = 1 WHERE 1"
alter "$db" "$tags" "CLEAR COLUMN other"

echo "-- lightweight updates"
query "CREATE TABLE $db.materialized_alias ENGINE = Alias('$db', '$tags')"
for table in "$tags" materialized_alias; do
    update "$db" "$table" "tags = map()"
    alter "$db" "$table" "UPDATE tags = map() WHERE 1 SETTINGS alter_update_mode = 'lightweight_force'"
    update "$db" "$table" "other = 1"
    alter "$db" "$table" "UPDATE other = 1 WHERE 1 SETTINGS alter_update_mode = 'lightweight_force'"
done

echo "-- the DEFAULT of a table of version 0 reads the column all_tags"
query "CREATE TABLE $db.ts_version_0 ENGINE = TimeSeries SETTINGS version = 0 TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(all_tags), all_tags Map(String, String) EPHEMERAL)"
alter "$db" "$(inner_tags ts_version_0)" "RENAME COLUMN all_tags TO labels"

echo "-- a database without UUIDs"
query "CREATE TABLE $ordinary_db.ts ENGINE = TimeSeries TAGS INNER COLUMNS (id UInt64 DEFAULT sipHash64(tags))"
alter "$ordinary_db" ".inner.tags.ts" "MODIFY COLUMN id DEFAULT cityHash64(tags)"
alter "$ordinary_db" ".inner.tags.ts" "MODIFY COLUMN id CODEC(ZSTD(3))"
alter "$ordinary_db" ".inner.tags.ts" "UPDATE tags = map() WHERE 1"
show_id "$ordinary_db" ".inner.tags.ts"

echo "-- an ordinary table"
query "CREATE TABLE $db.ordinary (id UInt64 DEFAULT sipHash64(tags), tags Map(String, String)) ENGINE = MergeTree ORDER BY tuple()"
alter "$db" ordinary "MODIFY COLUMN id DEFAULT cityHash64(tags)"
alter "$db" ordinary "MODIFY COLUMN id REMOVE DEFAULT"
alter "$db" ordinary "UPDATE tags = map() WHERE 1"
alter "$db" ordinary "CLEAR COLUMN tags"

echo "-- an external tags table"
query "CREATE TABLE $db.external_tags (id UInt64 DEFAULT sipHash64(tags), metric_name LowCardinality(String), tags Map(LowCardinality(String), String)) ENGINE = ReplacingMergeTree ORDER BY (metric_name, id)"
query "CREATE TABLE $db.ts_external ENGINE = TimeSeries SETTINGS version = 9 TAGS $db.external_tags"
alter "$db" external_tags "MODIFY COLUMN id DEFAULT cityHash64(tags)"
alter "$db" external_tags "UPDATE tags = map() WHERE 1"
show_id "$db" external_tags

echo "-- the setting id_generator of earlier versions"
query "CREATE TABLE $db.ts_inner ENGINE = TimeSeries SETTINGS version = 9, id_generator = 'sipHash64(tags)' TAGS INNER COLUMNS (id UInt64)"
for table in ts_inner ts_external; do
    echo "$table"
    alter "$db" "$table" "MODIFY SETTING id_generator = 'cityHash64(tags)'"
    alter "$db" "$table" "RESET SETTING id_generator"
    alter "$db" "$table" "MODIFY SETTING tags_deduplication_cache_size_bytes = 1000000"
done
query "SELECT name, extract(create_table_query, 'id_generator = \'[^\']*\''), extract(create_table_query, 'tags_deduplication_cache_size_bytes = \\\\d+') FROM system.tables WHERE database = '$db' AND name IN ('ts_inner', 'ts_external') ORDER BY name FORMAT TSVRaw"

query "DROP DATABASE $db"
query "DROP DATABASE $ordinary_db"
