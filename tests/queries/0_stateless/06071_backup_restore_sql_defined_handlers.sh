#!/usr/bin/env bash
# Tags: no-parallel
# no-parallel: `BACKUP TABLE system.handlers` takes every handler of the server, and restoring them would bring back
# the handlers which other tests have dropped since the backup.

# SQL-defined handlers (`CREATE HANDLER`) are backed up and restored through the `system.handlers` table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}"
H="h_${DB}"
P="/h_${DB}"
BASE="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"
U_DEFINER="u_definer_${DB}"
U_RESTORER="u_restorer_${DB}"
U_ADMIN="u_admin_${DB}"
U_SELF="u_self_${DB}"
backup_all="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_all')"
backup_two="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_two')"
backup_none="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_none')"
backup_self="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_self')"

show_handlers()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT replaceAll(name, '${DB}', 'DB'), replaceAll(create_query, '${DB}', 'DB')
        FROM system.handlers WHERE startsWith(name, '${H}_') ORDER BY name"
}

count_handlers()
{
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.handlers WHERE startsWith(name, '${H}_')"
}

drop_handlers()
{
    $CLICKHOUSE_CLIENT -q "
        DROP HANDLER IF EXISTS \`${H}_a_plain\`;
        DROP HANDLER IF EXISTS \`${H}_b_definer\`;
        DROP HANDLER IF EXISTS \`${H}_c_param\`;
        DROP HANDLER IF EXISTS \`${H}_d_none\`;
        DROP HANDLER IF EXISTS \`${H}_e_self\`;"
}

cleanup()
{
    drop_handlers
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${U_DEFINER}, ${U_RESTORER}, ${U_ADMIN}, ${U_SELF}"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (x UInt64) ENGINE = Memory;
    INSERT INTO t VALUES (42);
    CREATE USER ${U_DEFINER} NOT IDENTIFIED;
    GRANT SELECT ON ${DB}.t TO ${U_DEFINER};

    CREATE HANDLER \`${H}_a_plain\` URL '${P}/plain' AS SELECT 'plain' FORMAT TSV;
    CREATE HANDLER \`${H}_b_definer\` URL '${P}/definer' DEFINER = ${U_DEFINER} SQL SECURITY DEFINER AS SELECT x FROM ${DB}.t FORMAT TSV;
    CREATE HANDLER \`${H}_c_param\` URL PREFIX '${P}/param' METHODS (GET, POST) AS SELECT {a:UInt32} + 1 FORMAT TSV;"

echo '--- handlers before the backup ---'
show_handlers

echo '--- backup, drop, restore ---'
$CLICKHOUSE_CLIENT -q "BACKUP TABLE system.handlers TO ${backup_all}" | cut -f2
drop_handlers
count_handlers
$CLICKHOUSE_CLIENT -q "RESTORE TABLE system.handlers FROM ${backup_all}" | cut -f2
show_handlers

echo '--- the restored handlers are served ---'
${CLICKHOUSE_CURL} -sS "${BASE}${P}/plain"
${CLICKHOUSE_CURL} -sS "${BASE}${P}/definer"
${CLICKHOUSE_CURL} -sS "${BASE}${P}/param/x?param_a=41"

echo '--- by default an existing handler is kept ---'
$CLICKHOUSE_CLIENT -q "ALTER HANDLER \`${H}_a_plain\` AS SELECT 'changed' FORMAT TSV"
$CLICKHOUSE_CLIENT -q "RESTORE TABLE system.handlers FROM ${backup_all}" | cut -f2
${CLICKHOUSE_CURL} -sS "${BASE}${P}/plain"

echo "--- create_handler = 'create' fails on an existing handler ---"
$CLICKHOUSE_CLIENT -q "RESTORE TABLE system.handlers FROM ${backup_all} SETTINGS create_handler = 'create'" 2>&1 | grep -o -m1 "HANDLER_ALREADY_EXISTS"
${CLICKHOUSE_CURL} -sS "${BASE}${P}/plain"

echo "--- create_handler = 'replace' gives it the definition from the backup ---"
$CLICKHOUSE_CLIENT -q "RESTORE TABLE system.handlers FROM ${backup_all} SETTINGS create_handler = 'replace'" | cut -f2
${CLICKHOUSE_CURL} -sS "${BASE}${P}/plain"
show_handlers

echo '--- handlers are restored with the data of tables ---'
$CLICKHOUSE_CLIENT -q "DROP HANDLER \`${H}_c_param\`"
$CLICKHOUSE_CLIENT -q "RESTORE TABLE system.handlers FROM ${backup_all} SETTINGS restore_table_data = 0" | cut -f2
count_handlers

# The rest is about the rights of the user who restores. The remaining two handlers are backed up on their own:
# a user without full access could not create the handler with query parameters, so could not restore it either.
$CLICKHOUSE_CLIENT -q "BACKUP TABLE system.handlers TO ${backup_two}" | cut -f2
drop_handlers
$CLICKHOUSE_CLIENT -q "
    CREATE USER ${U_RESTORER} NOT IDENTIFIED;
    GRANT READ ON DISK TO ${U_RESTORER};"

echo '--- restoring handlers requires CREATE HANDLER ---'
$CLICKHOUSE_CLIENT --user "${U_RESTORER}" -q "RESTORE TABLE system.handlers FROM ${backup_two}" 2>&1 | grep -o -m1 "ACCESS_DENIED"
$CLICKHOUSE_CLIENT --user "${U_RESTORER}" -q "RESTORE TABLE system.handlers FROM ${backup_two}" 2>&1 | grep -o -m1 "CREATE HANDLER"

echo '--- a restored handler is checked as CREATE HANDLER checks it: its query ---'
$CLICKHOUSE_CLIENT -q "GRANT CREATE HANDLER ON *.* TO ${U_RESTORER}"
$CLICKHOUSE_CLIENT --user "${U_RESTORER}" -q "RESTORE TABLE system.handlers FROM ${backup_two}" 2>&1 | grep -o -m1 "ACCESS_DENIED"
$CLICKHOUSE_CLIENT --user "${U_RESTORER}" -q "RESTORE TABLE system.handlers FROM ${backup_two}" 2>&1 | grep -o -m1 "grant SELECT ON"

echo '--- and its definer; nothing is restored when one of the handlers is refused ---'
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${DB}.t TO ${U_RESTORER}"
$CLICKHOUSE_CLIENT --user "${U_RESTORER}" -q "RESTORE TABLE system.handlers FROM ${backup_two}" 2>&1 | grep -o -m1 "ACCESS_DENIED"
$CLICKHOUSE_CLIENT --user "${U_RESTORER}" -q "RESTORE TABLE system.handlers FROM ${backup_two}" 2>&1 | grep -o -m1 "SET DEFINER"
count_handlers

echo '--- with the grants the handlers are restored ---'
$CLICKHOUSE_CLIENT -q "GRANT SET DEFINER ON ${U_DEFINER} TO ${U_RESTORER}"
$CLICKHOUSE_CLIENT --user "${U_RESTORER}" -q "RESTORE TABLE system.handlers FROM ${backup_two}" | cut -f2
show_handlers
${CLICKHOUSE_CURL} -sS "${BASE}${P}/definer"

echo "--- create_handler = 'replace' requires ALTER HANDLER ---"
$CLICKHOUSE_CLIENT --user "${U_RESTORER}" -q "RESTORE TABLE system.handlers FROM ${backup_two} SETTINGS create_handler = 'replace'" 2>&1 | grep -o -m1 "Missing permissions: ALTER HANDLER"
$CLICKHOUSE_CLIENT -q "GRANT ALTER HANDLER ON *.* TO ${U_RESTORER}"
$CLICKHOUSE_CLIENT --user "${U_RESTORER}" -q "RESTORE TABLE system.handlers FROM ${backup_two} SETTINGS create_handler = 'replace'" | cut -f2

echo '--- RESTORE ON CLUSTER of handlers requires full access, as CREATE HANDLER ON CLUSTER does ---'
$CLICKHOUSE_CLIENT -q "GRANT CLUSTER ON *.* TO ${U_RESTORER}"
$CLICKHOUSE_CLIENT --user "${U_RESTORER}" -q "RESTORE TABLE system.handlers ON CLUSTER test_shard_localhost FROM ${backup_two}" 2>&1 | grep -o -m1 "requires a user with full access"
drop_handlers
$CLICKHOUSE_CLIENT -q "RESTORE TABLE system.handlers ON CLUSTER test_shard_localhost FROM ${backup_two}" | cut -f2
count_handlers

echo '--- which for a handler with SQL SECURITY NONE includes NAMED COLLECTION: its query can use any named collection ---'
# The hosts of the query run it with full access, so they would accept the handler for a user who cannot create it.
$CLICKHOUSE_CLIENT -q "
    CREATE HANDLER \`${H}_d_none\` URL '${P}/none' SQL SECURITY NONE AS SELECT 'none' FORMAT TSV;
    CREATE USER ${U_ADMIN} NOT IDENTIFIED;
    GRANT ALL ON *.* TO ${U_ADMIN} WITH GRANT OPTION;
    REVOKE NAMED COLLECTION ADMIN ON *.* FROM ${U_ADMIN};"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE system.handlers TO ${backup_none}" | cut -f2
drop_handlers
$CLICKHOUSE_CLIENT --user "${U_ADMIN}" -q "RESTORE TABLE system.handlers ON CLUSTER test_shard_localhost FROM ${backup_none}" 2>&1 | grep -o -m1 "ACCESS_DENIED"
$CLICKHOUSE_CLIENT --user "${U_ADMIN}" -q "RESTORE TABLE system.handlers ON CLUSTER test_shard_localhost FROM ${backup_none}" 2>&1 | grep -o -m1 "includes the NAMED COLLECTION privilege"
count_handlers
$CLICKHOUSE_CLIENT -q "GRANT NAMED COLLECTION ON * TO ${U_ADMIN}"
$CLICKHOUSE_CLIENT --user "${U_ADMIN}" -q "RESTORE TABLE system.handlers ON CLUSTER test_shard_localhost FROM ${backup_none}" | cut -f2
count_handlers
${CLICKHOUSE_CURL} -sS "${BASE}${P}/none"

echo '--- a restore of handlers is refused where CREATE HANDLER is: with allow_ddl = 0 ---'
drop_handlers
$CLICKHOUSE_CLIENT --allow_ddl 0 -q "RESTORE TABLE system.handlers FROM ${backup_two}" 2>&1 | grep -o -m1 "QUERY_IS_PROHIBITED"
count_handlers

echo '--- the definer of a restored handler is not required to exist: users are restored on their own ---'
drop_handlers
$CLICKHOUSE_CLIENT -q "DROP USER ${U_DEFINER}"
$CLICKHOUSE_CLIENT -q "RESTORE TABLE system.handlers FROM ${backup_two}" | cut -f2
show_handlers

echo '--- a session limited by GRANTS needs SET DEFINER to restore a handler that runs as its own user ---'
drop_handlers
$CLICKHOUSE_CLIENT -q "
    CREATE USER ${U_SELF} IDENTIFIED WITH plaintext_password BY 'full',
        plaintext_password BY 'limited' GRANTS (CREATE HANDLER ON *.*, SELECT ON ${DB}.t, READ ON DISK),
        plaintext_password BY 'definer' GRANTS (CREATE HANDLER ON *.*, SELECT ON ${DB}.t, READ ON DISK, SET DEFINER ON ${U_SELF});
    GRANT CREATE HANDLER ON *.*, READ ON DISK, SET DEFINER ON ${U_SELF} TO ${U_SELF};
    GRANT SELECT ON ${DB}.t TO ${U_SELF};"
$CLICKHOUSE_CLIENT --user "${U_SELF}" --password full -q "CREATE HANDLER \`${H}_e_self\` URL '${P}/self' DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT x FROM ${DB}.t FORMAT TSV"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE system.handlers TO ${backup_self}" | cut -f2
drop_handlers
$CLICKHOUSE_CLIENT --user "${U_SELF}" --password limited -q "RESTORE TABLE system.handlers FROM ${backup_self}" 2>&1 | grep -o -m1 "SET DEFINER"
count_handlers
$CLICKHOUSE_CLIENT --user "${U_SELF}" --password definer -q "RESTORE TABLE system.handlers FROM ${backup_self}" | cut -f2
count_handlers
