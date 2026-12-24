#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: starts `clickhouse keeper`, an entrypoint the fasttest build does not have.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `keeper_server.http_control.handlers` chooses which endpoint groups the HTTP control listener
# serves: `<defaults/>` asks for all of them, a `<rule>` for the one its `<handler><type>` names,
# which then binds that group's paths documented under "Endpoints" in
# docs/concepts/features/tools-and-utilities/clickhouse-keeper-http-api.mdx. The section is read
# only where `http_control.port` is set, which no stateless config does - hence the own keeper.
if ! "$CLICKHOUSE_BINARY" help 2>&1 | grep -qF 'clickhouse keeper [args]'; then
    exit 0
fi

TMP_DIR="$(mktemp -d "${CLICKHOUSE_TMP}/keeper_http_control_rules.XXXXXX")"
KPID=""
trap 'kill "$KPID" 2>/dev/null ; wait "$KPID" 2>/dev/null ; rm -rf "$TMP_DIR"' EXIT  # keeper first

# Three free ports are needed, and keeper refuses a raft port equal to its own tcp_port, so none may
# be left at 0. A block is drawn at random and a collision retried rather than probed for: nothing
# here differs between the concurrent copies, so a derived port repeats and probe-then-bind races.
# The draw avoids the ephemeral range, which a loaded runner keeps nearly full with its own source
# ports and their TIME_WAIT; a pool of every port leaves one block, so that falls back to all.
read -r EPH_LO EPH_HI <<< "$(cat /proc/sys/net/ipv4/ip_local_port_range 2>/dev/null)"
: "${EPH_LO:=32768}" "${EPH_HI:=60999}"
POOL_LO=1024 POOL_HI=$((EPH_LO - 1))
[ "$((EPH_LO - 1024))" -lt "$((65535 - EPH_HI))" ] && { POOL_LO=$((EPH_HI + 1)) ; POOL_HI=65535 ; }
POOL_BLOCKS=$(((POOL_HI - 2 - POOL_LO) / 4 + 1))
[ "$POOL_BLOCKS" -lt 256 ] && { POOL_LO=1024 ; POOL_HI=65535 ; POOL_BLOCKS=16128 ; }

# $1 = <handlers> body. Each attempt draws its own block, and logs to the console so that the one
# captured stream holds everything the keeper said.
function write_config()
{
    HTTP_PORT=$((POOL_LO + RANDOM % POOL_BLOCKS * 4))
    BASE_URL="http://127.0.0.1:${HTTP_PORT}"
    rm -rf "${TMP_DIR}/coordination" ; : > "${TMP_DIR}/keeper.out"
    cat > "${TMP_DIR}/keeper_config.xml" <<EOF
<clickhouse><listen_host>127.0.0.1</listen_host>
    <logger><level>information</level><console>1</console></logger>
    <keeper_server><server_id>1</server_id><tcp_port>$((HTTP_PORT + 1))</tcp_port>
        <http_control><port>${HTTP_PORT}</port><handlers>$1</handlers></http_control>
        <storage_path>${TMP_DIR}/coordination</storage_path>
        <coordination_settings><force_sync>false</force_sync><heart_beat_interval_ms>100</heart_beat_interval_ms>
            <election_timeout_lower_bound_ms>200</election_timeout_lower_bound_ms>
            <election_timeout_upper_bound_ms>400</election_timeout_upper_bound_ms></coordination_settings>
        <raft_configuration><server><id>1</id><hostname>127.0.0.1</hostname>
            <port>$((HTTP_PORT + 2))</port></server></raft_configuration></keeper_server>
</clickhouse>
EOF
}

# A rule has to name a handler type, and the section may hold nothing but `rule` and `defaults`:
# either way the configuration is refused and the keeper does not start. A port collision stops the
# keeper before it reads the section, so such an attempt is retried. $1 = <handlers>, $2 = the code.
function expect_refused()
{
    local said='' rc=0
    for _ in $(seq 1 10); do
        write_config "$1"
        timeout 60 "$CLICKHOUSE_BINARY" keeper --config="${TMP_DIR}/keeper_config.xml" \
            > "${TMP_DIR}/keeper.out" 2>&1
        rc=$?
        said="$(cat "${TMP_DIR}/keeper.out")"
        [ "$rc" = 124 ] && break
        case "$said" in *"($2)"*) break ;; esac
    done
    case "$said" in *"($2)"*) echo "$2" ;; *) echo "FAIL: no $2" ; echo "$said" >&2 ;; esac
    [ "$rc" != 124 ] && echo 'refuses to start' || echo 'FAIL: started without the listener'
}

echo '--- a rule whose handler type is missing'
expect_refused '<defaults/><rule><url>/probe</url><handler/></rule>' INVALID_CONFIG_PARAMETER
echo '--- an element that is neither rule nor defaults'
expect_refused '<not_a_rule><handler><type>ready</type></handler></not_a_rule>' UNKNOWN_ELEMENT_IN_CONFIG

# One rule per group that serves endpoints and nothing else, so what answers is what those rules
# built. `ready` is left out - `<defaults/>` would add it - so its path shows only the named groups.
echo '--- one rule per handler type'
OWNED=0
for _ in $(seq 1 10); do
    write_config '<rule><handler><type>dashboard</type></handler></rule>
                  <rule><handler><type>commands</type></handler></rule>
                  <rule><handler><type>storage</type></handler></rule>
                  <rule><handler><type>jemalloc</type></handler></rule>'
    "$CLICKHOUSE_BINARY" keeper --config="${TMP_DIR}/keeper_config.xml" > "${TMP_DIR}/keeper.out" 2>&1 &
    KPID=$!
    # A copy that drew the same block answers these paths too, and trusting it would send the
    # requests to a keeper that copy then stops. The captured stream names the address this process
    # listens on (programs/keeper/Keeper.cpp), and `tail --pid` ends the wait when the keeper exits.
    timeout 60 grep -qF "Listening for HTTP Control: ${BASE_URL}" \
        <(tail -n +1 -f --pid="$KPID" "${TMP_DIR}/keeper.out") && OWNED=1
    [ "$OWNED" = 1 ] && break
    kill "$KPID" 2>/dev/null ; wait "$KPID" 2>/dev/null
done
[ "$OWNED" = 1 ] || { echo 'FAIL: the control listener never came up' ; cat "${TMP_DIR}/keeper.out" >&2 ; }

# $1 = label, $2 = path, $3 = a fixed string the body must hold, where that is asserted. A path no
# handler of the factory claims is answered by the factory itself with 404, so the status tells a
# built handler from a missing one, and the body which group answered. The listener above starts
# only once the keeper dispatcher reached its quorum, so nothing here has to be waited for.
function probe()
{
    local code body='-'
    code="$(${CLICKHOUSE_CURL} -o "${TMP_DIR}/body" -w '%{http_code}' --max-time 10 "${BASE_URL}$2")"
    [ -n "$3" ] && { body=no ; grep -qF -- "$3" "${TMP_DIR}/body" && body=yes ; }
    printf '%s\t%s\t%s\n' "$1" "$code" "$body"
}

probe 'dashboard' '/dashboard' '<!DOCTYPE html'
probe 'jemalloc' '/jemalloc' 'JEMALLOC_CONFIG'
# These two answers are decoded by the group's own handler, so they say more than a status that was
# merely not a 404: `ruok` runs in the keeper, and the keeper system node holds its api version.
probe 'commands' '/api/v1/commands?command=ruok' '"result":"imok"'
probe 'storage' '/api/v1/storage/keeper?children=true' '"api_version"'
probe 'ready, which no rule asked for' '/ready'
