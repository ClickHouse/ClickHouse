#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A user or role is stored as a list of ATTACH queries, and a newer server can store an access type that this one does not
# know (after a rollback). Loading such a definition skips the unknown type in a GRANT. In a REVOKE it revokes everything
# grantable on the same target instead, which must equal a typed `REVOKE ALL ON <target>`: the `ref_*` entities get their
# grants from typed statements and are compared with the `k_*` ones. A REVOKE whose target can be a parameter is rejected.

D="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}.access"
D2="${D}2"
OUT="${D}.out"
ERR="${D}.err"
rm -rf "${D}" "${D2}"

# A private --path gives each step an access storage of its own to rewrite.
local_query()
{
    local dir="$1"
    shift
    ${CLICKHOUSE_LOCAL} --path "${dir}" "$@" -- --max_server_memory_usage=8G --memory_worker_use_cgroup=0
}

# name|definition that replaces the stored file of an entity. `GRANT ALL ON *.*` is stored this way for the references too:
# the default user of clickhouse-local cannot grant ALL.
write_definitions()
{
    local dir="$1"
    local -A id
    while IFS=$'\t' read -r name entity_id; do
        id[$name]="$entity_id"
    done < "${dir}.ids"
    while IFS='|' read -r name def; do
        [ -z "$name" ] && continue
        printf '%s\n' "$def" > "${dir}/access/${id[$name]:?}.sql"
    done
}

IDS_QUERY="SELECT name, id FROM system.users WHERE name != 'default' UNION ALL SELECT name, id FROM system.roles FORMAT TSV"

local_query "${D}" -q "CREATE USER k_grant, k_revoke, k_revoke_go, k_revoke_col, k_revoke_global, ref_revoke, ref_revoke_go, ref_revoke_col; CREATE ROLE k_role, ref_role; ${IDS_QUERY}" > "${D}.ids"

write_definitions "${D}" <<'CASES'
k_grant|ATTACH USER k_grant; ATTACH GRANT SELECT, NO SUCH ACCESS TYPE, INSERT ON db1.* TO k_grant WITH GRANT OPTION; ATTACH GRANT NO SUCH ACCESS TYPE(c), SELECT(a) ON db2.t TO k_grant; ATTACH GRANT NO SUCH ACCESS TYPE ON * TO k_grant;
k_revoke|ATTACH USER k_revoke; ATTACH GRANT ALL ON *.* TO k_revoke; ATTACH REVOKE SELECT, NO SUCH ACCESS TYPE ON db1.* FROM k_revoke;
k_revoke_go|ATTACH USER k_revoke_go; ATTACH GRANT ALL ON *.* TO k_revoke_go WITH GRANT OPTION; ATTACH REVOKE GRANT OPTION FOR NO SUCH ACCESS TYPE ON db1.t FROM k_revoke_go;
k_revoke_col|ATTACH USER k_revoke_col; ATTACH GRANT ALL ON *.* TO k_revoke_col; ATTACH REVOKE NO SUCH ACCESS TYPE(c) ON db1.t FROM k_revoke_col;
k_revoke_global|ATTACH USER k_revoke_global; ATTACH GRANT ALL ON *.* TO k_revoke_global WITH GRANT OPTION; ATTACH REVOKE GRANT OPTION FOR NO SUCH ACCESS TYPE ON *.* FROM k_revoke_global;
k_role|ATTACH ROLE k_role; ATTACH GRANT ALL ON *.* TO k_role; ATTACH REVOKE INSERT, NO SUCH ACCESS TYPE ON db1.* FROM k_role;
ref_revoke|ATTACH USER ref_revoke; ATTACH GRANT ALL ON *.* TO ref_revoke;
ref_revoke_go|ATTACH USER ref_revoke_go; ATTACH GRANT ALL ON *.* TO ref_revoke_go WITH GRANT OPTION;
ref_revoke_col|ATTACH USER ref_revoke_col; ATTACH GRANT ALL ON *.* TO ref_revoke_col;
ref_role|ATTACH ROLE ref_role; ATTACH GRANT ALL ON *.* TO ref_role;
CASES

local_query "${D}" -q "
    REVOKE ALL ON db1.* FROM ref_revoke;
    REVOKE GRANT OPTION FOR ALL ON db1.t FROM ref_revoke_go;
    REVOKE ALL(c) ON db1.t FROM ref_revoke_col;
    REVOKE ALL ON db1.* FROM ref_role;"

grants()
{
    echo "(SELECT arraySort(groupArray(tuple(access_type, database, table, column, is_partial_revoke, grant_option))) FROM system.grants WHERE $1 = '$2')"
}

local_query "${D}" -q "
    SHOW GRANTS FOR k_grant;
    SHOW GRANTS FOR k_revoke_global;
    SELECT 'k_revoke', $(grants user_name k_revoke) = $(grants user_name ref_revoke);
    SELECT 'k_revoke_go', $(grants user_name k_revoke_go) = $(grants user_name ref_revoke_go);
    SELECT 'k_revoke_col', $(grants user_name k_revoke_col) = $(grants user_name ref_revoke_col);
    SELECT 'k_role', $(grants role_name k_role) = $(grants role_name ref_role);
    SELECT name FROM system.users WHERE startsWith(name, 'k_') ORDER BY name;"

# A separate directory, so the rejected definitions cannot break `system.users` above.
local_query "${D2}" -q "CREATE USER k_revoke_param, k_revoke_nodb, k_revoke_mixed_name, k_revoke_mixed_star; ${IDS_QUERY}" > "${D2}.ids"

write_definitions "${D2}" <<'CASES'
k_revoke_param|ATTACH USER k_revoke_param; ATTACH GRANT ALL ON *.* TO k_revoke_param; ATTACH REVOKE CREATE USER, NO SUCH ACCESS TYPE ON foo FROM k_revoke_param;
k_revoke_nodb|ATTACH USER k_revoke_nodb; ATTACH GRANT ALL ON *.* TO k_revoke_nodb; ATTACH REVOKE NO SUCH ACCESS TYPE ON foo FROM k_revoke_nodb;
k_revoke_mixed_name|ATTACH USER k_revoke_mixed_name; ATTACH GRANT ALL ON *.* TO k_revoke_mixed_name; ATTACH REVOKE SELECT, NO SUCH ACCESS TYPE ON foo FROM k_revoke_mixed_name;
k_revoke_mixed_star|ATTACH USER k_revoke_mixed_star; ATTACH GRANT ALL ON *.* TO k_revoke_mixed_star; ATTACH REVOKE SELECT, NO SUCH ACCESS TYPE ON * FROM k_revoke_mixed_star;
CASES

# A query per entity, without `--ignore-error`: on this version it does not print the exceptions it skips.
for name in k_revoke_param k_revoke_nodb k_revoke_mixed_name k_revoke_mixed_star; do
    local_query "${D2}" -q "SHOW GRANTS FOR ${name}"
done > "${OUT}" 2> "${ERR}"
cat "${OUT}"
while IFS=$'\t' read -r name entity_id; do
    printf '%s\t%s\n' "${name}" "$(grep -F "${entity_id}.sql" "${ERR}" | grep -oE '\([A-Z_]+\)$' | tr -d '()')"
done < <(sort "${D2}.ids")

# Statements that a user runs still reject an unknown access type.
local_query "${D2}" --ignore-error -q "GRANT NO SUCH ACCESS TYPE ON *.* TO k_revoke_param; REVOKE NO SUCH ACCESS TYPE ON db1.* FROM k_revoke_param;" 2>&1 | grep -c '^Syntax error'

rm -rf "${D}" "${D2}" "${D}.ids" "${D2}.ids" "${OUT}" "${ERR}"
