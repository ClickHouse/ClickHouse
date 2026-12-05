#!/bin/bash
set -eo pipefail

docker run --rm -i --network none --user 0:0 --entrypoint /bin/sh "$1" -se <<'SH'
# Restrict account lookups to files so NSS cannot synthesize an entry for root.
printf 'passwd: files\ngroup: files\n' > /etc/nsswitch.conf
: > /etc/passwd
: > /etc/group

ids="$(clickhouse su 0:0 sh -ec 'id -u; id -g')"
if [ "$ids" != "$(printf '0\n0')" ]; then
    printf 'Expected child UID and GID 0, got:\n%s\n' "$ids" >&2
    exit 1
fi

# Make ID 0 resolvable again so a fallback to root would run the child.
printf 'root:x:0:0:root:/root:/bin/sh\n' > /etc/passwd
printf 'root:x:0:\n' > /etc/group

check_unknown_name() {
    if output="$(clickhouse su "$1" sh -c 'echo child-executed' 2>&1)"; then
        printf 'Unexpected success for %s:\n%s\n' "$1" "$output" >&2
        return 1
    fi
    case "$output" in
        *child-executed*)
            printf 'Child ran for %s:\n%s\n' "$1" "$output" >&2
            return 1
            ;;
        *"$2"*) ;;
        *)
            printf 'Unexpected error for %s:\n%s\n' "$1" "$output" >&2
            return 1
            ;;
    esac
}

check_unknown_name missing_clickhouse_user 'User missing_clickhouse_user is not found in the system'
check_unknown_name :missing_clickhouse_group 'Group missing_clickhouse_group is not found in the system'
SH
