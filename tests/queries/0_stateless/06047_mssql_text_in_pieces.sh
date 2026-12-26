#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the login to SQL Server needs TLS and the double-byte code pages need ICU, and the build of the fast test has neither OpenSSL nor ICU.

# A text of SQL Server is converted to UTF-8 as it arrives, a piece at a time, and a piece may end inside a character.
# A large value is not kept in memory in the encoding of SQL Server next to the result of its conversion.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mssql.lib
. "$CUR_DIR"/mssql.lib

LOGIN="'tester', 'Pass word 😀'"
OPTIONS="SETTINGS trust_server_certificate = 1"

# What the fake server has in the rows of the table: see `text_for_pieces` and `japanese_text_for_pieces` in its code.
UNICODE_TEXT="concat(repeat('x', id % 100), arrayStringConcat(arrayMap(i -> concat('😀é世', toString(i)), range(400))))"
JAPANESE_TEXT="concat(repeat('x', id % 100), arrayStringConcat(arrayMap(i -> concat('ソ表ｱあ', toString(i)), range(400))))"

function check_texts()
{
    local source="'127.0.0.1:$MSSQL_PORT', 'testdb'"

    echo "--- $1: the rows, and for every column the number of rows with the text that is expected"
    $CLICKHOUSE_CLIENT -q "
        SELECT count(),
            countIf(c_nvarchar = $UNICODE_TEXT), countIf(c_nvarchar_max = $UNICODE_TEXT), countIf(c_ntext = $UNICODE_TEXT),
            countIf(c_varchar_932 = $JAPANESE_TEXT), countIf(c_varchar_max_932 = $JAPANESE_TEXT), countIf(c_text_932 = $JAPANESE_TEXT),
            countIf(c_varchar_max_utf8 = $UNICODE_TEXT)
        FROM mssql($source, 'pieces', $LOGIN, $OPTIONS) WHERE id < 100;"

    echo "--- $1: texts that end inside a character"
    $CLICKHOUSE_CLIENT -q "
        SELECT count(),
            countIf(c_nvarchar = concat($UNICODE_TEXT, '�')), countIf(c_nvarchar_max = concat($UNICODE_TEXT, '�')), countIf(c_ntext = $UNICODE_TEXT),
            countIf(c_varchar_932 = concat($JAPANESE_TEXT, '�')), countIf(c_varchar_max_932 = concat($JAPANESE_TEXT, '�')),
            countIf(c_text_932 = concat($JAPANESE_TEXT, '�')), countIf(c_varchar_max_utf8 = concat($UNICODE_TEXT, unhex('E4B8')))
        FROM mssql($source, 'pieces', $LOGIN, $OPTIONS) WHERE id >= 100;"
}

start_fake_mssql_server main
check_texts "Packets of the default size"

# The text takes 24 MiB in ClickHouse as well, and the string of the column grows up to 32 MiB by doubling: 48 MiB at the
# moment when it grows for the last time. With the value in UTF-16 kept next to it, the query needed more than 100 MiB.
echo "--- A value of 24 MiB in UTF-16 is read with a limit of 75 MiB of memory; the same text made by ClickHouse"
$CLICKHOUSE_CLIENT -q "
    SELECT length(payload), sipHash64(payload)
    FROM mssql('127.0.0.1:$MSSQL_PORT', 'testdb', 'large_value', $LOGIN, $OPTIONS)
    SETTINGS max_memory_usage = '75Mi';
    SELECT length(repeat(repeat('ю', 4096), 3072) AS text), sipHash64(text);"

start_fake_mssql_server small_packets --packet-size 512
check_texts "Packets of 512 bytes"

# The size of a packet without its header is odd: the packets end in the middle of the code units of UTF-16.
start_fake_mssql_server odd_packets --packet-size 521
check_texts "Packets of 521 bytes"
