#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Lookups in a hashed dictionary with a simple key prefetch the cells of the hash tables for the keys ahead in a block,
# if the hash tables do not fit in the L2 cache. The dictionaries of the test have 300 thousand keys, which is a hash
# table of several megabytes or more. The results must be the same as without the dictionary: for found and for missing
# keys, for blocks shorter and longer than the distance of the prefetch, with one and with several shards, and for
# complex keys, which are not prefetched.

# The keys of the dictionaries are the even numbers below 600000.
KEYS=300000
FOUND="k % 2 = 0 AND k < 2 * $KEYS"

function check()
{
    local layout=$1
    local key_type=$2
    local key=$3

    local queries="
        DROP DICTIONARY IF EXISTS d;
        DROP DICTIONARY IF EXISTS d_nullable;
        DROP DICTIONARY IF EXISTS d_keys;

        CREATE DICTIONARY d (id $key_type, v UInt64, s String, n Nullable(UInt32))
        PRIMARY KEY id
        SOURCE(CLICKHOUSE(QUERY 'SELECT number * 2 AS id, number * 3 + 1 AS v, toString(number) AS s, if(number % 3 = 0, NULL, toUInt32(number)) AS n FROM numbers($KEYS)'))
        LAYOUT($layout) LIFETIME(0);

        -- The lookup of dictHas is in the first attribute, and the keys with NULL are apart from the hash table.
        CREATE DICTIONARY d_nullable (id $key_type, n Nullable(UInt32))
        PRIMARY KEY id
        SOURCE(CLICKHOUSE(QUERY 'SELECT number * 2 AS id, if(number % 3 = 0, NULL, toUInt32(number)) AS n FROM numbers($KEYS)'))
        LAYOUT($layout) LIFETIME(0);

        CREATE DICTIONARY d_keys (id $key_type)
        PRIMARY KEY id
        SOURCE(CLICKHOUSE(QUERY 'SELECT number * 2 AS id FROM numbers($KEYS)'))
        LAYOUT($layout) LIFETIME(0);

        SELECT '$layout';
    "

    # The keys of the last case are in order and in blocks of the default size, and the keys of the others are not.
    # The small blocks are around the distance of the prefetch, which is 16 keys. There are only a few of them:
    # a query with hundreds of blocks takes seconds under the thread fuzzer of the flaky check.
    # All the cases are in one query, because under MSan the analysis of a query this large takes longer than its lookups.
    # A case reads its keys in a subquery with its own block size, and the first column is the largest of its blocks.
    local keys=""
    local rows_and_block_size
    for rows_and_block_size in "8 1" "60 15" "64 16" "68 17" "132 33" "70000 65409" "20000 0"
    do
        local rows=${rows_and_block_size% *}
        local block_size=${rows_and_block_size#* }
        local case_keys="SELECT $block_size AS block_size, toUInt64(intHash64(number) % 700000) AS k
            FROM (SELECT number FROM numbers($rows) SETTINGS max_block_size = $block_size)"
        if [ "$block_size" = 0 ]
        then
            case_keys="SELECT $block_size AS block_size, number * 7 AS k FROM numbers($rows)"
        fi
        keys+="${keys:+ UNION ALL }$case_keys"
    done

    queries+="
        SELECT
            if(block_size = 0, 0, max(blockSize())),
            sum(dictGet('d', 'v', $key)) = sum(if($FOUND, intDiv(k, 2) * 3 + 1, 0)) AS get_number,
            sum(dictGetOrDefault('d', 'v', $key, toUInt64(7))) = sum(if($FOUND, intDiv(k, 2) * 3 + 1, 7)) AS get_or_constant,
            sum(dictGetOrDefault('d', 'v', $key, k + 5)) = sum(if($FOUND, intDiv(k, 2) * 3 + 1, k + 5)) AS get_or_expression,
            sum(cityHash64(dictGet('d', 's', $key))) = sum(cityHash64(if($FOUND, toString(intDiv(k, 2)), ''))) AS get_string,
            sum(dictGet('d', 'n', $key)) = sum(if($FOUND AND intDiv(k, 2) % 3 != 0, intDiv(k, 2), 0)) AS get_nullable,
            countIf(dictGet('d', 'n', $key) IS NULL) = countIf(NOT ($FOUND AND intDiv(k, 2) % 3 != 0)) AS get_null,
            sum(dictHas('d', $key)) = countIf($FOUND) AS has,
            sum(dictHas('d_nullable', $key)) = countIf($FOUND) AS has_nullable,
            sum(dictHas('d_keys', $key)) = countIf($FOUND) AS has_keys
        FROM ($keys)
        GROUP BY block_size
        ORDER BY block_size = 0, block_size;
    "

    queries+="
        DROP DICTIONARY d;
        DROP DICTIONARY d_nullable;
        DROP DICTIONARY d_keys;
    "

    $CLICKHOUSE_CLIENT --query "$queries"
}

check "HASHED()" UInt64 k
check "SPARSE_HASHED()" UInt64 k
check "HASHED(SHARDS 4)" UInt64 k
check "SPARSE_HASHED(SHARDS 4)" UInt64 k
check "HASHED(MAX_LOAD_FACTOR 0.98)" UInt64 k
check "SPARSE_HASHED(MAX_LOAD_FACTOR 0.98)" UInt64 k
check "COMPLEX_KEY_HASHED()" UInt64 "tuple(k)"
check "COMPLEX_KEY_SPARSE_HASHED()" UInt64 "tuple(k)"
