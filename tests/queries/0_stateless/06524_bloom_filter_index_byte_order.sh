#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database
# no-object-storage: the query attaches a directory on the local disk, and there the table data lives on
# object storage.
# no-replicated-database: a Replicated database enqueues the query before the path is resolved against
# `user_files`, and the DDL worker then rejects the path as outside of `user_files`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `clickhouse-local` writes the skip indexes of the table `attached` and the server reads them. When the tests run
# against an s390x server, the tool is little-endian and the server is big-endian, so the test fails if the indexes
# depend on the byte order of the host. The server writes the table `own` itself.
# No filter here has a length that is a multiple of 8 bytes, so the last word of each filter is stored in part.

staged="${CLICKHOUSE_TEST_UNIQUE_NAME}_staged"

definition="
(
    n UInt64,
    ip IPv6,
    token String,
    ngram String,
    INDEX i_n n TYPE bloom_filter GRANULARITY 1,
    INDEX i_ip ip TYPE bloom_filter GRANULARITY 1,
    INDEX i_token token TYPE tokenbf_v1(12, 2, 0) GRANULARITY 1,
    INDEX i_ngram ngram TYPE ngrambf_v1(3, 100, 2, 0) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 10"

rows="
SELECT number, toIPv6('2001:db8::' || hex(number)), 'w' || number || ' z', 'user_' || number * 123456789
FROM numbers(1000)"

$CLICKHOUSE_LOCAL --path "$USER_FILES_PATH/$staged" --allow_deprecated_database_ordinary=1 --query "
    CREATE DATABASE staging ENGINE = Ordinary;
    CREATE TABLE staging.attached $definition;
    INSERT INTO staging.attached $rows"

$CLICKHOUSE_CLIENT --query "
    ATTACH TABLE attached FROM '$staged/data/staging/attached/' $definition;
    CREATE TABLE own $definition;
    INSERT INTO own $rows"

function check()
{
    local column=$1
    local values=$2

    for table in attached own
    do
        $CLICKHOUSE_CLIENT --query "
            SELECT '$table', '$column', count() FROM $table WHERE $column IN ($values)
            SETTINGS force_data_skipping_indices = 'i_$column'"
    done
}

check n "7, 107, 207, 307, 407, 507, 607, 707, 807, 907"
check ip "'2001:db8::7', '2001:db8::6b', '2001:db8::cf', '2001:db8::133', '2001:db8::197',
    '2001:db8::1fb', '2001:db8::25f', '2001:db8::2c3', '2001:db8::327', '2001:db8::38b'"
check token "'w7 z', 'w107 z', 'w207 z', 'w307 z', 'w407 z', 'w507 z', 'w607 z', 'w707 z', 'w807 z', 'w907 z'"
check ngram "'user_864197523', 'user_13209876423', 'user_25555555323', 'user_37901234223', 'user_50246913123',
    'user_62592592023', 'user_74938270923', 'user_87283949823', 'user_99629628723', 'user_111975307623'"

$CLICKHOUSE_CLIENT --query "DROP TABLE attached; DROP TABLE own"
rm -rf "${USER_FILES_PATH:?}/$staged"
