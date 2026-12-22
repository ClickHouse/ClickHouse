#!/usr/bin/env bash

# `clickhouse su` must set HOME/USER/LOGNAME to the user it drops to, as `su`/`login` do. Otherwise the
# child keeps the caller's values (e.g. root's HOME=/root, unreadable to an unprivileged user) and
# anything resolving the home directory from $HOME breaks. We corrupt all three (so each assertion is
# load-bearing) and check the child sees the target's passwd values. Only the `clickhouse su` applet is
# exercised; no server is started.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# $1 = label, $2 = user spec (uid or name), $3 = group spec. Expected values come from the target's own
# passwd entry (getent accepts a uid or a name), so the assertions hold whichever account we drop to.
check() {
    local label="$1" user_spec="$2" group_spec="$3"
    local pw exp_home exp_user out h u l
    pw=$(getent passwd "$user_spec")
    exp_home=$(echo "$pw" | cut -d: -f6)
    exp_user=$(echo "$pw" | cut -d: -f1)
    out=$(HOME=/root/clickhouse-su-bogus-home USER=clickhouse-su-bogus-user LOGNAME=clickhouse-su-bogus-logname \
        "$CLICKHOUSE_BINARY" su "$user_spec:$group_spec" sh -c 'printf "%s\n%s\n%s\n" "$HOME" "$USER" "$LOGNAME"')
    h=$(echo "$out" | sed -n 1p)
    u=$(echo "$out" | sed -n 2p)
    l=$(echo "$out" | sed -n 3p)
    [ "$h" = "$exp_home" ] && echo "$label HOME: OK" || echo "$label HOME: FAIL got='$h' want='$exp_home'"
    [ "$u" = "$exp_user" ] && echo "$label USER: OK" || echo "$label USER: FAIL got='$u' want='$exp_user'"
    [ "$l" = "$exp_user" ] && echo "$label LOGNAME: OK" || echo "$label LOGNAME: FAIL got='$l' want='$exp_user'"
}

# Numeric spec must target a non-zero uid to cover the numeric-non-zero passwd branch: the current uid
# when non-root, else a resolved non-zero account (the test runner is root).
if [ "$(id -u)" -ne 0 ]; then
    num_user=$(id -u)
    num_group=$(id -g)
else
    num_user=$(getent passwd nobody | cut -d: -f3)
    num_group=$(getent passwd nobody | cut -d: -f4)
fi

if [ -z "$(getent passwd "$(id -un)")" ] || [ -z "$num_user" ] || [ -z "$(getent passwd "$num_user")" ]; then
    echo "@@SKIP@@ required passwd entries unavailable"
    exit 0
fi

check numeric "$num_user" "$num_group"      # getpwuid_r / numeric-non-zero branch
check named "$(id -un)" "$(id -gn)"          # getpwnam_r / getgrnam_r branch
