#!/usr/bin/env bash
# A `Buffer` writes into its destination with the identity of the user whose rows it writes. The `Too many parts`
# checks registered in advance for the tables behind it must be authorized with that identity as well: a user who
# may insert into the buffer and into an `Alias` behind it, but not into the table behind the alias, must receive
# `ACCESS_DENIED` rather than a `TOO_MANY_PARTS` error telling the number and the sizes of the parts of that table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06502_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $user;

    CREATE TABLE private_dst (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS parts_to_throw_insert = 1;
    SYSTEM STOP MERGES private_dst;
    INSERT INTO private_dst VALUES (100);
    CREATE TABLE public_alias ENGINE = Alias('${CLICKHOUSE_DATABASE}.private_dst');
    -- max_rows = 0: every block is written directly into the destination.
    CREATE TABLE public_buffer (n UInt64)
        ENGINE = Buffer(currentDatabase(), public_alias, 1, 1000000, 1000000, 0, 0, 1000000000, 1000000000);

    CREATE USER $user IDENTIFIED WITH no_password;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.public_buffer TO $user;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.public_alias TO $user;
"

$CLICKHOUSE_CLIENT --user "$user" -q "INSERT INTO public_buffer VALUES (1)" 2>&1 | grep -o -m1 -E 'ACCESS_DENIED|TOO_MANY_PARTS'

# With the right to insert into the table behind the alias its limit applies.
$CLICKHOUSE_CLIENT -q "GRANT INSERT ON ${CLICKHOUSE_DATABASE}.private_dst TO $user"
$CLICKHOUSE_CLIENT --user "$user" -q "INSERT INTO public_buffer VALUES (1)" 2>&1 | grep -o -m1 -E 'ACCESS_DENIED|TOO_MANY_PARTS'

$CLICKHOUSE_CLIENT -q "
    SELECT n FROM private_dst ORDER BY n;
    DROP USER $user;
    DROP TABLE public_buffer;
    DROP TABLE public_alias;
    DROP TABLE private_dst;
"
