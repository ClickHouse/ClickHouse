#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the encryption functions are not available in the fast test build

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# `CREATE TABLE ... AS` copies a default with secret arguments only with `INHERIT TABLE SECRETS` on the source, and the check
# comes before the copied default is evaluated, so its value cannot show in an exception. A secret `TTL` that the copy
# drops needs no `INHERIT TABLE SECRETS`.

db=${CLICKHOUSE_DATABASE}
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
${CLICKHOUSE_CLIENT} <<EOL
CREATE TABLE $db.src
(
    x UInt64,
    y UInt64 DEFAULT toUInt64(if(currentUser() = '$user',
        decrypt('aes-128-ecb', encrypt('aes-128-ecb', 'private_marker', 'test-key-1234567'), 'test-key-1234567'), '1'))
) ENGINE = MergeTree ORDER BY x;
CREATE TABLE $db.src_ttl
(
    x DateTime,
    y UInt64 TTL x + toIntervalSecond(length(decrypt('aes-128-ecb', encrypt('aes-128-ecb', 'marker', 'test-key-1234567'), 'test-key-1234567')))
) ENGINE = MergeTree ORDER BY x;
CREATE USER $user;
GRANT SHOW COLUMNS ON $db.src TO $user;
GRANT SHOW COLUMNS ON $db.src_ttl TO $user;
GRANT CREATE TABLE ON $db.dst TO $user;
GRANT CREATE TABLE ON $db.dst_memory TO $user;
GRANT TABLE ENGINE ON Memory TO $user;
EOL

output=$(${CLICKHOUSE_CLIENT} --user "$user" -q "CREATE TABLE $db.dst AS $db.src" 2>&1)
echo "$output" | grep -o -m1 "ACCESS_DENIED"
echo "$output" | grep -c "private_marker"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 'dst'"
${CLICKHOUSE_CLIENT} --user "$user" -q "CREATE TABLE $db.dst_memory AS $db.src_ttl ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 'dst_memory'"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
