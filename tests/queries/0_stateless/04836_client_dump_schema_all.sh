#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: dumps every database of the server.
# `clickhouse-client --dump-schema` without a list dumps every database except the excluded ones.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

run "
CREATE DATABASE ${D}_a;
CREATE TABLE ${D}_a.t (x UInt8) ENGINE = Memory;
CREATE DATABASE ${D}_b;
"
$CLICKHOUSE_CLIENT --dump-schema --dump-schema-exclude="default,${D}_b" > "$WORK/all.sql" 2>/dev/null
echo "rc=$?"
heads "$WORK/all.sql" | grep -E ' d_(a|b)(\.|$)'
echo "default: $(grep -cE '^CREATE DATABASE (IF NOT EXISTS )?default$' "$WORK/all.sql")"

echo '--- a user whose profile allows only queries shorter than a list of every database'
long=$(printf 'l%.0s' {1..90})
long_databases=()
for i in {1..25}; do long_databases+=("${D}_${long}_$i"); done
q="CREATE USER ${D}_short IDENTIFIED WITH no_password SETTINGS max_query_size = 2000; GRANT SHOW ON *.* TO ${D}_short; "
for db in "${long_databases[@]}"; do q+="CREATE DATABASE $db; "; done
run "$q"
$CLICKHOUSE_CLIENT --user "${D}_short" --dump-schema --dump-schema-exclude="default,${D}_b" > "$WORK/short.sql" 2>/dev/null
echo "rc=$? long-named databases: $(grep -c "^CREATE DATABASE ${D}_${long}_" "$WORK/short.sql")"
# Excluding them too names the dumped databases instead.
excluded=$(IFS=,; echo "${long_databases[*]}")
$CLICKHOUSE_CLIENT --user "${D}_short" --dump-schema --dump-schema-exclude="default,${D}_b,$excluded" > "$WORK/short.sql" 2>/dev/null
echo "rc=$? long-named databases: $(grep -c "^CREATE DATABASE ${D}_${long}_" "$WORK/short.sql") d_a: $(grep -c "^CREATE DATABASE ${D}_a$" "$WORK/short.sql")"

drop "${long_databases[@]}"
run "DROP USER ${D}_short"
drop "${D}_a" "${D}_b"
rm -rf "$WORK"
