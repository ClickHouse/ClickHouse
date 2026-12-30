#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# access_control_path holds one access entity per <uuid>.sql file, written as a list of ATTACH
# queries (docs/reference/settings/server-settings/settings/access-control.mdx#access_control_path).
# deserializeAccessEntityImpl in src/Access/AccessEntityIO.cpp is the reader and it enforces that
# shape: a file carries exactly one CREATE, a GRANT needs its user or role attached before it, and
# a file that attaches nothing is refused. Each case below replaces the stored file of one user with
# a definition that breaks one of those rules, then reads it back.
#
# SHOW CREATE USER is the trigger: DiskAccessStorage keeps the names from users.list and parses the
# file only when the entity is first read, so the rejection reaches the client as
# INCORRECT_ACCESS_ENTITY_DEFINITION. The .list files are deliberately left intact - with
# need_rebuild_lists.mark absent the storage takes the lazy read path instead of the rebuild, which
# reads the same files through tryReadEntityFile and would swallow the error.

D="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}.access"
OUT="${D}.out"
ERR="${D}.err"
rm -rf "${D}"

# A private --path is what gives this test an access storage of its own to corrupt; the shared
# server's one must stay untouched. The server settings after -- keep a second server process out of
# the container's cgroup limit, as 04902_access_entity_map_setting_round_trip.sh does.
local_query()
{
    ${CLICKHOUSE_LOCAL} --path "${D}" "$@" -- --max_server_memory_usage=8G --memory_worker_use_cgroup=0
}

NAMES="one_entity two_users user_then_role user_then_policy user_then_quota user_then_profile grant_without_entity no_entity"

# The server writes the eight definition files itself, so every file starts out valid. The uuid that
# names each file is the id of the entity.
declare -A ID
while IFS=$'\t' read -r name id; do
    ID[$name]="$id"
done < <(local_query -q "CREATE USER ${NAMES// /, }; SELECT name, id FROM system.users WHERE name != 'default' FORMAT TSV")

# name|definition that replaces the stored file. An empty definition means a zero-byte file: no
# query is parsed at all, so no entity is attached.
ORDER=""
while IFS='|' read -r name def; do
    [ -z "$name" ] && continue
    ORDER="${ORDER} ${name}"
    if [ -n "$def" ]; then
        printf '%s\n' "$def" > "${D}/access/${ID[$name]:?}.sql"
    else
        : > "${D}/access/${ID[$name]:?}.sql"
    fi
done <<'CASES'
two_users|ATTACH USER two_users; ATTACH USER extra;
user_then_role|ATTACH USER user_then_role; ATTACH ROLE extra;
user_then_policy|ATTACH USER user_then_policy; ATTACH ROW POLICY extra ON db.t;
user_then_quota|ATTACH USER user_then_quota; ATTACH QUOTA extra;
user_then_profile|ATTACH USER user_then_profile; ATTACH SETTINGS PROFILE extra;
grant_without_entity|ATTACH GRANT SELECT ON *.* TO grant_without_entity;
no_entity|
CASES

# One process reads all eight users. --ignore-error keeps it going past each rejection; the error of
# a given case is the one naming that case's file.
QUERIES="SHOW CREATE USER one_entity;"
for name in ${ORDER}; do
    QUERIES="${QUERIES} SHOW CREATE USER ${name};"
done
local_query --ignore-error -q "${QUERIES}" > "${OUT}" 2> "${ERR}"

# The file nobody rewrote still reads back, which is what makes the seven rejections meaningful: the
# lazy read path ran and the entities were not dropped from the lists.
{ printf 'one_entity\t'; cat "${OUT}"; }

for name in ${ORDER}; do
    printf '%s\t%s\n' "${name}" "$(grep -F "${ID[$name]}.sql" "${ERR}" | grep -oE '\([A-Z_]+\)$' | tr -d '()')"
done

rm -rf "${D}" "${OUT}" "${ERR}"
