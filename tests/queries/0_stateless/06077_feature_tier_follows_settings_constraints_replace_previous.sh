#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `allow_feature_tier = 1` rejects a statement "when it moves such a setting for some user even though
# it names no setting: ... assigning a settings profile, ... or dropping an override by omission"
# (src/Core/ServerSettings.cpp, `allow_feature_tier`). Whether dropping one of two profiles moves the
# setting follows `access_control_improvements.settings_constraints_replace_previous`
# (docs/concepts/features/configuration/settings/constraints-on-settings.mdx, "Multiple constraint
# profiles"): enabled, "the last constraint is used and all previous ones are ignored"; disabled,
# "every unset type of constraint is taken from the previous profile".
# In both runs below `pb` gives the EXPERIMENTAL setting `wait_changes_become_visible_timeout_ms`
# MAX 10000 and says nothing about readonly, `u` is `PROFILE pa, PROFILE pb`, and the statement drops
# `pa`. The flag is the only difference, together with the one element of `pa` whose kind the two modes
# treat differently:
#   enabled:  `pa` makes the setting READONLY. The mode replaces the writability of every previous
#             element, so `pb` leaves `u` writable before the statement as well as after it, and
#             dropping `pa` takes nothing away.
#   disabled: `pa` gives the setting MIN 2000. The mode keeps a bound the next element does not set,
#             so `u` has MIN 2000 before the statement and no lower bound after it: the setting moves.
# Each asserted row is the one the session of `u` sees as well: `SettingsConstraints::set` overwrites a
# bound only when the new element sets one (src/Access/SettingsConstraints.cpp:147-150), so dropping a
# profile that carries the only MIN really drops that MIN, and it assigns the writability of every
# element unconditionally (line 156), so `pb` really leaves `u` writable. The two remaining cells of
# the matrix are the ones where the tier check and that path disagree; they are deliberately not
# asserted, see https://github.com/ClickHouse/ClickHouse/issues/139021 .
# `max_insert_threads` is PRODUCTION, so its READONLY and WRITABLE elements never decide the answer.
# The profiles are written while no tier is restricted, so the access storage needs a path.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${dir}"

# $1: the value of `settings_constraints_replace_previous`. $2: the element of `pa` for the restricted
# setting. Drops `pa` from `u` at each tier, prints the error code name and then what `u` is left with.
# The statement names no setting: only the constraints `u` resolves to decide.
function drop_pa()
{
    local replace="$1"
    local flag="--access_control_improvements.settings_constraints_replace_previous=${replace}"
    local out

    ${CLICKHOUSE_LOCAL} --path "${dir}/${replace}" -m -q "
        CREATE SETTINGS PROFILE pa SETTINGS $2, max_insert_threads READONLY;
        CREATE SETTINGS PROFILE pb SETTINGS wait_changes_become_visible_timeout_ms MAX 10000,
                                            max_insert_threads WRITABLE, allow_backup = 1;
        CREATE USER u SETTINGS PROFILE pa, PROFILE pb;
    " -- "${flag}"

    for tier in 1 0; do
        out=$(${CLICKHOUSE_LOCAL} --path "${dir}/${replace}" -q "ALTER USER u SETTINGS PROFILE pb" \
                  -- "--allow_feature_tier=${tier}" "${flag}" 2>&1)
        echo -n "replace_previous=${replace} allow_feature_tier=${tier}: "
        if [ -z "${out}" ]; then
            echo "allowed"
        else
            echo "${out}" | grep -oE '\([A-Z_]+\)$' | tail -n 1 | tr -d '()'
        fi
        ${CLICKHOUSE_LOCAL} --path "${dir}/${replace}" -q "SHOW CREATE USER u" -- "${flag}"
    done
}

drop_pa 1 "wait_changes_become_visible_timeout_ms READONLY"
drop_pa 0 "wait_changes_become_visible_timeout_ms MIN 2000"

rm -rf "${dir}"
