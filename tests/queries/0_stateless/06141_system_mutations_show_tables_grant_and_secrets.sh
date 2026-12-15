#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the encryption functions are not available in the fast test build

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `system.mutations` applies the `SHOW TABLES` privilege to every row it returns. `SHOW TABLES` has
# the level `TABLE`, and "a user has the `SHOW` privilege if it has any other privilege concerning
# the specified table" (docs/reference/statements/grant.mdx, section SHOW), so a user without the
# global privilege sees a mutation only when it holds `SHOW TABLES` on the whole database or on that
# very table. One query reads both databases, so the per-database decision and the per-table
# decision are taken in the same block: the database-wide grant skips the per-table check, the
# single-table grant turns it on and keeps only the granted row. The same filter on
# `system.detached_tables` is asserted by 06061_system_detached_tables_show_tables_grant.
#
# The `command` column is "the mutation command string" (docs/reference/system-tables/mutations.mdx)
# and the stored text is the real one, so its secrets are masked on the way out. They are shown only
# when the `display_secrets_in_show_and_select` server setting and the
# `format_display_secrets_in_show_and_select` format setting are both on and the user holds
# `displaySecretsInShowAndSelect` (docs/reference/settings/server-settings/settings/other.mdx).

db_one="${CLICKHOUSE_DATABASE}"       # the user holds SHOW TABLES on one of its two tables
db_all="${CLICKHOUSE_DATABASE}_all"   # the user holds SHOW TABLES on the whole database
u="mutations_reader_${CLICKHOUSE_TEST_UNIQUE_NAME}"
key='Sixteen byte key'

query="SELECT if(database = '${db_all}', 'db_all', 'db_one') AS d, table
    FROM system.mutations
    WHERE database IN ('${db_one}', '${db_all}')
    ORDER BY d, table"

echo "=== the default user holds the global privilege: all three mutations ==="
${CLICKHOUSE_CLIENT} <<EOL
CREATE DATABASE ${db_all} ENGINE = Atomic;
CREATE TABLE ${db_one}.granted (k UInt64, s String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE ${db_one}.not_granted (k UInt64, s String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE ${db_all}.whole_database (k UInt64, s String) ENGINE = MergeTree ORDER BY k;
INSERT INTO ${db_one}.granted VALUES (1, 'a');
INSERT INTO ${db_one}.not_granted VALUES (1, 'a');
INSERT INTO ${db_all}.whole_database VALUES (1, 'a');
ALTER TABLE ${db_one}.granted UPDATE s = 'b' WHERE k = 1 SETTINGS mutations_sync = 2;
ALTER TABLE ${db_one}.not_granted UPDATE s = 'b' WHERE k = 1 SETTINGS mutations_sync = 2;
ALTER TABLE ${db_all}.whole_database UPDATE s = 'b' WHERE k = 1 SETTINGS mutations_sync = 2;
CREATE USER ${u} IDENTIFIED WITH no_password;
GRANT SELECT ON system.mutations TO ${u};
GRANT SHOW TABLES ON ${db_all}.* TO ${u};
GRANT SHOW TABLES ON ${db_one}.granted TO ${u};
${query};
EOL

# The restricted user needs a session of its own; the HTTP interface gives it one.
echo "=== granted on one whole database and on one table of the other ==="
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -H "X-ClickHouse-User: ${u}" -d "${query}"

# The stateless test server does not enable the `display_secrets_in_show_and_select` server setting,
# so the unmasked `command` is only reachable from a `clickhouse local` that turns it on.
config="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.xml"
trap 'rm -f "${config}"' EXIT
echo '<clickhouse><display_secrets_in_show_and_select>1</display_secrets_in_show_and_select></clickhouse>' > "${config}"

secrets_query="CREATE TABLE mutated (k UInt64, s String) ENGINE = MergeTree ORDER BY k;
INSERT INTO mutated VALUES (1, 'plain');
ALTER TABLE mutated UPDATE s = hex(encrypt('aes-128-ecb', s, '${key}')) WHERE k = 1 SETTINGS mutations_sync = 2;
SELECT countIf(command LIKE '%${key}%') AS key_shown, countIf(command LIKE '%[HIDDEN]%') AS key_masked
    FROM system.mutations WHERE table = 'mutated'"

echo "=== the server setting, the format setting and the privilege all allow it: the key is shown ==="
${CLICKHOUSE_LOCAL} --config-file "${config}" --format_display_secrets_in_show_and_select 1 --query "${secrets_query}"
echo "=== the format setting alone does not disclose the key ==="
${CLICKHOUSE_LOCAL} --format_display_secrets_in_show_and_select 1 --query "${secrets_query}"

${CLICKHOUSE_CLIENT} --query "DROP USER ${u}"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE ${db_all}"
