#!/bin/bash
# Verify that `clickhouse su` treats a numeric UID/GID 0 as an ID even when no account has it,
# and that an unknown user or group name is an error instead of a fallback to root.
set -eo pipefail

image="$1"

tools_dir=""
busybox_cid=""
trap '[ -z "$busybox_cid" ] || docker rm -f "$busybox_cid" > /dev/null; rm -rf ${tools_dir:+"$tools_dir"}' EXIT

# The default image is built `FROM scratch` and has neither a shell nor `id`:
# mount a statically linked busybox with the applets the test needs and put it first in `PATH`.
shell_args=(--entrypoint /bin/sh)
if ! docker run --rm --entrypoint /bin/sh "$image" -c true > /dev/null 2>&1; then
    tools_dir="$(mktemp -d)"
    busybox_cid="$(docker create busybox:musl)"
    docker cp "$busybox_cid:/bin/busybox" "$tools_dir/busybox"
    docker rm -f "$busybox_cid" > /dev/null
    busybox_cid=""
    for applet in sh id printf; do
        ln -s busybox "$tools_dir/$applet"
    done
    chmod 755 "$tools_dir" "$tools_dir/busybox"
    shell_args=(-v "$tools_dir":/busybox:ro --entrypoint /busybox/sh -e PATH=/busybox:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin)
fi

docker run --rm -i --network none --user 0:0 "${shell_args[@]}" "$image" -se <<'SH'
# Restrict account lookups to files so NSS cannot synthesize an entry for root.
# The `FROM scratch` image uses `musl`, which reads the files directly.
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
