#!/usr/bin/env bash

# The setting `deduplicate_strings_on_read` makes the MergeTree readers return a String column
# as a ColumnReplicated with the repeated values stored once. It must not change the result of any query,
# so the same queries are run with and without it, for both serializations of String and both part formats.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

QUERIES="
SELECT count(), sum(cityHash64(repeated)), sum(cityHash64(runs)), sum(cityHash64(mostly_empty)), sum(cityHash64(unique)), sum(cityHash64(switching)) FROM t;
SELECT repeated, count(), min(runs), max(mostly_empty), sum(length(unique)) FROM t GROUP BY repeated ORDER BY repeated LIMIT 5;
SELECT runs, mostly_empty, unique FROM t WHERE id % 1000 = 7 ORDER BY id LIMIT 5;
SELECT count() FROM t WHERE repeated LIKE '%_3%';
SELECT count(), sum(length(runs)) FROM t PREWHERE match(repeated, '_3') WHERE mostly_empty != '';
SELECT upper(repeated) AS u, length(runs) AS l, count() FROM t WHERE id > 50000 GROUP BY u, l ORDER BY u, l LIMIT 5;
SELECT repeated, repeated.size, length(repeated), empty(mostly_empty) FROM t ORDER BY id DESC LIMIT 3;
SELECT DISTINCT mostly_empty FROM t ORDER BY mostly_empty LIMIT 5;
SELECT id, repeated, runs FROM t ORDER BY repeated DESC, id LIMIT 5;
SELECT concat(repeated, '/', runs, '/', mostly_empty) FROM t ORDER BY id LIMIT 3 OFFSET 12345;
SELECT repeated, nullable, low_cardinality, fixed, array FROM t WHERE id IN (0, 99999) ORDER BY id;
SELECT a.repeated, b.runs, b.unique FROM t AS a INNER JOIN t AS b ON a.id = b.id + 1 WHERE a.id < 5 ORDER BY a.id;
SELECT uniqExact(repeated), uniqExact(runs), uniqExact(mostly_empty), uniqExact(unique), uniqExact(switching) FROM t;
SELECT id, repeated FROM t ORDER BY id LIMIT 2 BY repeated LIMIT 5;
SELECT id, runs, row_number() OVER (PARTITION BY repeated ORDER BY id) AS n FROM t ORDER BY id LIMIT 5 OFFSET 500;
SELECT arrayJoin([repeated, runs, mostly_empty]) AS x, count() FROM t GROUP BY x ORDER BY count() DESC, x LIMIT 5;
SELECT repeated, runs, mostly_empty, switching FROM t WHERE id IN (64999, 65000, 65001) ORDER BY id FORMAT JSONEachRow;
SELECT sum(cityHash64(repeated, runs)), sum(cityHash64(mostly_empty, id)) FROM t WHERE NOT ignore(unique);
SELECT count(), sum(cityHash64(repeated, runs)) FROM tiny_blocks SETTINGS max_block_size = 3;
SELECT repeated, runs FROM tiny_blocks ORDER BY id LIMIT 3 OFFSET 100 SETTINGS max_block_size = 3;
SELECT count(), sum(cityHash64(repeated)), sum(cityHash64(version)) FROM replacing FINAL;
SELECT repeated, version FROM replacing FINAL WHERE id < 3 ORDER BY id;
SELECT count(), max(length(value)), sum(cityHash64(value)) FROM long_values;
SELECT substring(value, 1, 5), length(value), count() FROM long_values GROUP BY ALL ORDER BY ALL;
"

function test()
{
    local serialization=$1
    local min_bytes_for_wide_part=$2

    echo "serialization: $serialization, min_bytes_for_wide_part: $min_bytes_for_wide_part"

    $CLICKHOUSE_CLIENT --query "
        DROP TABLE IF EXISTS t;
        DROP TABLE IF EXISTS tiny_blocks;
        DROP TABLE IF EXISTS long_values;
        DROP TABLE IF EXISTS unique_values;
        DROP TABLE IF EXISTS replacing;
        DROP TABLE IF EXISTS copy;

        CREATE TABLE t
        (
            id UInt64,
            repeated String,
            runs String,
            mostly_empty String,
            unique String,
            switching String,
            nullable Nullable(String),
            low_cardinality LowCardinality(String),
            fixed FixedString(4),
            array Array(String)
        )
        ENGINE = MergeTree ORDER BY id
        SETTINGS index_granularity = 8192, min_bytes_for_wide_part = $min_bytes_for_wide_part, min_rows_for_wide_part = 0,
            string_serialization_version = '$serialization', serialization_info_version = 'with_types';

        -- The values of the last column are unique in the first part of the table and repeated in the rest.
        INSERT INTO t SELECT
            number,
            'value_' || toString(number % 37),
            'run_' || toString(intDiv(number, 1000)),
            if(number % 20 = 0, 'phrase ' || toString(number % 300), ''),
            'unique_' || toString(number),
            if(number < 70000, 'unique_' || toString(number), 'repeated'),
            if(number % 3 = 0, NULL, 'nullable_' || toString(number % 5)),
            'low_cardinality_' || toString(number % 5),
            toFixedString(toString(number % 9), 4),
            ['array_' || toString(number % 5), '']
        FROM numbers(100000);

        -- A table to read in blocks of a few rows. It is small, because every block takes a lot of time
        -- in the builds that inject delays into the threads.
        CREATE TABLE tiny_blocks (id UInt64, repeated String, runs String)
        ENGINE = MergeTree ORDER BY id
        SETTINGS index_granularity = 8192, min_bytes_for_wide_part = $min_bytes_for_wide_part, min_rows_for_wide_part = 0,
            string_serialization_version = '$serialization', serialization_info_version = 'with_types';

        INSERT INTO tiny_blocks SELECT number, 'value_' || toString(number % 7), 'run_' || toString(intDiv(number, 10)) FROM numbers(300);

        -- Values that do not fit into one buffer of the uncompressed data.
        CREATE TABLE long_values (id UInt64, value String)
        ENGINE = MergeTree ORDER BY id
        SETTINGS index_granularity = 8192, min_bytes_for_wide_part = $min_bytes_for_wide_part, min_rows_for_wide_part = 0,
            string_serialization_version = '$serialization', serialization_info_version = 'with_types';

        INSERT INTO long_values SELECT number, repeat(toString(number % 3) || 'abcdefgh', 30000 + number % 3) FROM numbers(60);

        -- Values without repetitions, enough of them for a block to be much larger than what the match finder needs to give up.
        CREATE TABLE unique_values (id UInt64, value String)
        ENGINE = MergeTree ORDER BY id
        SETTINGS index_granularity = 8192, min_bytes_for_wide_part = $min_bytes_for_wide_part, min_rows_for_wide_part = 0,
            string_serialization_version = '$serialization', serialization_info_version = 'with_types';

        INSERT INTO unique_values SELECT number, 'unique_' || toString(number) FROM numbers(300000);

        -- Rows to merge at the time of the query. The deduplication is not applied to queries with FINAL.
        CREATE TABLE replacing (id UInt64, repeated String, version String)
        ENGINE = ReplacingMergeTree ORDER BY id
        SETTINGS index_granularity = 8192, min_bytes_for_wide_part = $min_bytes_for_wide_part, min_rows_for_wide_part = 0,
            string_serialization_version = '$serialization', serialization_info_version = 'with_types';

        SYSTEM STOP MERGES replacing;
        INSERT INTO replacing SELECT number, 'value_' || toString(number % 7), 'first' FROM numbers(20000);
        INSERT INTO replacing SELECT number * 2, 'value_' || toString(number % 5), 'second' FROM numbers(20000);
    "

    local plain
    local deduplicated
    plain=$($CLICKHOUSE_CLIENT --deduplicate_strings_on_read 0 --query "$QUERIES" 2>&1)
    deduplicated=$($CLICKHOUSE_CLIENT --deduplicate_strings_on_read 1 --deduplicate_strings_on_read_min_compression_ratio 0 --query "$QUERIES" 2>&1)

    # The results do not depend on the serialization and on the part format either, so they are printed once.
    if [ -z "$REFERENCE" ]
    then
        REFERENCE=$plain
        echo "$plain"
    elif [ "$plain" == "$REFERENCE" ]
    then
        echo "The results are the same as of the first variant"
    else
        echo "The results differ from the first variant"
        diff <(echo "$REFERENCE") <(echo "$plain")
    fi

    if [ "$plain" == "$deduplicated" ]
    then
        echo "The results with the deduplication are identical"
    else
        echo "The results with the deduplication differ"
        diff <(echo "$plain") <(echo "$deduplicated")
    fi

    # The values are really deduplicated: the profile event says how many of them were not copied.
    # There are 37 different values, and every one of them is stored once in a block, so the exact number depends on the block size.
    # (The columns cache keeps the columns ordinary, and a subcolumn is read instead of the column for some functions.)
    $CLICKHOUSE_CLIENT --deduplicate_strings_on_read 1 --deduplicate_strings_on_read_min_compression_ratio 0 \
        --use_columns_cache 0 --optimize_functions_to_subcolumns 0 --max_threads 1 \
        --print-profile-events --profile-events-delay-ms=-1 \
        --query "SELECT sum(cityHash64(repeated)) FROM t FORMAT Null" 2>&1 \
        | grep -o -e 'StringDeduplicationValuesDeduplicated: [0-9]*' -e Exception | sort -u \
        | awk '{ if ($1 == "StringDeduplicationValuesDeduplicated:" && $2 > 90000) print "Most of the values are deduplicated"; else print }'

    # Without the setting they are not.
    $CLICKHOUSE_CLIENT --deduplicate_strings_on_read 0 --max_threads 1 \
        --print-profile-events --profile-events-delay-ms=-1 \
        --query "SELECT sum(cityHash64(repeated)) FROM t FORMAT Null" 2>&1 \
        | grep -c -e 'StringDeduplicationValuesDeduplicated' -e Exception

    # When the values turn out to be different, the match finder is given up in the middle of a block as well,
    # not only for the next blocks: 65536 values are enough to find it out, and the batch that is being read finishes.
    # (Otherwise all the 300000 values of the block go through the match finder.)
    $CLICKHOUSE_CLIENT --deduplicate_strings_on_read 1 --deduplicate_strings_on_read_min_compression_ratio 0 \
        --use_columns_cache 0 --optimize_functions_to_subcolumns 0 --max_threads 1 \
        --max_block_size 300000 --preferred_block_size_bytes 0 \
        --print-profile-events --profile-events-delay-ms=-1 \
        --query "SELECT sum(cityHash64(value)) FROM unique_values FORMAT Null" 2>&1 \
        | grep -o -e 'StringDeduplicationValuesRead: [0-9]*' -e Exception | sort -u \
        | awk '{ if ($1 == "StringDeduplicationValuesRead:" && $2 >= 65536 && $2 < 131072) print "The match finder is given up within a block"; else print }'

    # The values that are not stored twice were read from the part as well, so the limit on the bytes to read
    # counts every row with its value, as it does without the setting: about 1 MB, not the 0.1 MB of the indexes.
    for deduplicate in 0 1
    do
        $CLICKHOUSE_CLIENT --deduplicate_strings_on_read $deduplicate --deduplicate_strings_on_read_min_compression_ratio 0 \
            --max_bytes_to_read 500000 \
            --query "SELECT count() FROM t WHERE NOT ignore(repeated)" 2>&1 \
            | grep -o -m1 'TOO_MANY_BYTES' || echo "The limit on the bytes to read was not reached"
    done

    # The deduplicated columns can be written to another table.
    $CLICKHOUSE_CLIENT --deduplicate_strings_on_read 1 --deduplicate_strings_on_read_min_compression_ratio 0 --query "
        CREATE TABLE copy AS t;
        INSERT INTO copy SELECT * FROM t;
        SELECT count(), sum(cityHash64(repeated, runs, mostly_empty, unique, switching)) FROM copy;
        SELECT count(), sum(cityHash64(repeated, runs, mostly_empty, unique, switching)) FROM t;
    "

    # And read after a lightweight delete and a mutation that is not applied yet.
    $CLICKHOUSE_CLIENT --deduplicate_strings_on_read 1 --deduplicate_strings_on_read_min_compression_ratio 0 --query "
        DELETE FROM t WHERE id % 3 = 1;
        SELECT count(), sum(cityHash64(repeated, runs, mostly_empty)) FROM t;
        SELECT count(), sum(cityHash64(repeated, runs, mostly_empty)) FROM copy WHERE id % 3 != 1;
    "

    $CLICKHOUSE_CLIENT --query "
        DROP TABLE t;
        DROP TABLE tiny_blocks;
        DROP TABLE long_values;
        DROP TABLE unique_values;
        DROP TABLE replacing;
        DROP TABLE copy;
    "
}

REFERENCE=""

test single_stream 0
test with_size_stream 0
test single_stream 1000000000000
test with_size_stream 1000000000000
