#!/usr/bin/env bash
# Tags: no-fasttest, zookeeper, no-replicated-database
# Tag no-fasttest: the `S3Queue` engine is not built in the fast test.
# Tag zookeeper: a queue keeps its processed pointers under `keeper_path` in Keeper.
# Tag no-replicated-database: replicated DDL would create the same queue on every replica of the
# database, all sharing one `keeper_path`, so another replica could consume the objects while the
# rows below are counted in the local `MergeTree` sink of the initiating replica only.

# `partitioning_mode = 'regex'` takes the partition key of a queue out of the file name:
# `partition_regex` is the "Regex to extract named capture groups from filename. All named groups are
# captured. Use partition_component to specify which group is the partition key", and
# `partition_component` the "Name of the capture group from partition_regex to use as partition key"
# (their descriptions in src/Storages/ObjectStorageQueue/ObjectStorageQueueSettings.cpp). In
# `ordered` mode each partition keeps its own processed pointer `<keeper_path>/processed/<key>`
# instead of the single `<keeper_path>/processed` of a queue without partitioning, so the children of
# `<keeper_path>/processed` printed below are the keys the queue has extracted.
#
# The key is taken from the file name alone, so two objects that differ only in their directories
# share one partition. A regex that cannot name a key - no capture group at all, an unnamed group, no
# match, or a `partition_component` that is not one of its groups - yields no key: the parser reports
# that in the server log, the queue keeps only `<keeper_path>/processed`, and the file is still read
# exactly once.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `send_logs_level`: the parser reports a regex that cannot name a key with LOG_ERROR, and those
# lines would otherwise arrive at the client. The rows below are the assertion instead.
# `ast_fuzzer_any_query`: a replayed `CREATE` would be a second queue on the same `keeper_path`.
CLIENT="$CLICKHOUSE_CLIENT --send_logs_level=fatal --ast_fuzzer_any_query 0"
KEEPER="/clickhouse/$CLICKHOUSE_DATABASE/06038"
TSV3='a UInt64, b UInt64, c UInt64'
# `buckets` and `processing_threads_num`: with more than one bucket the pointers of a queue move
# under `<keeper_path>/buckets/<n>/processed`, and `buckets` defaults to the number of threads.
SETTINGS="mode = 'ordered', buckets = 1, processing_threads_num = 1, partitioning_mode = 'regex',
          polling_min_timeout_ms = 1, polling_max_timeout_ms = 1, polling_backoff_ms = 0"
$CLIENT -q "CREATE TABLE rows_read (tag String, one UInt8) ENGINE = MergeTree ORDER BY tag"

# $1 case, $2 partition_regex, $3 partition_component, $4 file glob, $5 format, $6 columns
create_queue()
{
    $CLIENT -mn -q "
CREATE TABLE queue_$1 ($6) ENGINE = S3Queue(s3_conn, filename = '$4', format = '$5')
SETTINGS $SETTINGS, partition_regex = '$2', partition_component = '$3', keeper_path = '$KEEPER/$1';
CREATE MATERIALIZED VIEW mv_$1 TO rows_read AS SELECT '$1' AS tag, 1 AS one FROM queue_$1;"
}

# $1 case: the rows the queue has read and the names of its processed pointers.
show()
{
    $CLIENT -q "SELECT '$1', (SELECT count() FROM rows_read WHERE tag = '$1'),
        '[' || arrayStringConcat(arraySort(groupArray(name)), ' ') || ']'
        FROM system.zookeeper WHERE path = '$KEEPER/$1/processed'"
    $CLIENT -mn -q "DROP TABLE mv_$1; DROP TABLE queue_$1;"
}

# `a.tsv`, `b.tsv` and `c.tsv` hold four rows of three numbers each, so one partition per name.
# `SYSTEM FLUSH OBJECT STORAGE QUEUE` waits until the named object has been processed, which is when
# its pointer is in Keeper.
create_queue key '^(?P<letter>[abc])[.]tsv$' letter '{a,b,c}.tsv' TSV "$TSV3"
for f in a b c
do
    $CLIENT -q "SYSTEM FLUSH OBJECT STORAGE QUEUE queue_key PATH '$f.tsv'"
done
show key

# Both objects are named `sample.parquet` and differ only in the directory `column1=...`, so the name
# `sample` is the only partition: the directories are not part of the key.
create_queue basename '^(?P<base>[a-z]+)[.]parquet$' base \
    'hive_partitioning/column0=Arthur/column1=*/sample.parquet' Parquet \
    'column0 String, column1 String, column3 String'
for d in '' ABC
do
    $CLIENT -q "SYSTEM FLUSH OBJECT STORAGE QUEUE queue_basename
                PATH 'hive_partitioning/column0=Arthur/column1=$d/sample.parquet'"
done
show basename

# None of the four regexes below can name a key for `a.tsv`.
# `tsv` matches the name but captures nothing, so there is no group to name.
create_queue nogroup 'tsv' letter 'a*.tsv' TSV "$TSV3"
# `([.]tsv)` is a second, unnamed group, while all groups must be named.
create_queue unnamed '(?P<letter>[abc])([.]tsv)' letter 'a*.tsv' TSV "$TSV3"
# This regex names a group and is well formed, but it does not match `a.tsv` at all.
create_queue nomatch '^(?P<letter>[0-9])[.]tsv$' letter 'a*.tsv' TSV "$TSV3"
# `other` is not one of the groups of the regex.
create_queue nocomponent '^(?P<letter>[abc])[.]tsv$' other 'a*.tsv' TSV "$TSV3"

# A queue without a key cannot be awaited with `SYSTEM FLUSH OBJECT STORAGE QUEUE`: that statement
# never returns for a file whose partition key is empty, see
# https://github.com/ClickHouse/ClickHouse/issues/137525 . So wait until every one of the four has
# committed its unpartitioned pointer `<keeper_path>/processed` instead. No `sleep`: starting the
# client for the next round is the pause between two reads of Keeper.
READY="SELECT count() = 4 FROM system.zookeeper
       WHERE path IN ('$KEEPER/nogroup', '$KEEPER/unnamed', '$KEEPER/nomatch', '$KEEPER/nocomponent')
         AND name = 'processed'"
for _ in {1..200}
do
    [ "$($CLIENT -q "$READY")" = 1 ] && break
done

for c in nogroup unnamed nomatch nocomponent
do
    show "$c"
done

$CLIENT -q "DROP TABLE rows_read"
