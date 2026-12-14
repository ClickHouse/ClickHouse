#!/usr/bin/env bash
# Tags: no-fasttest, no-openssl-fips
# no-fasttest: the fast test build has no SSH key authentication.
# no-openssl-fips: authenticates with an ssh-ed25519 key, which is not FIPS-approved and is rejected on FIPS builds.

# With `ssh_key_auth.allow_legacy_clients` set to `false`, the server refuses `ssh_key` logins from clients
# that sign the legacy message without the host name. The test starts its own server, because the shared
# test server keeps the default and accepts such clients. A broken `ssh_key_auth` section must fail the start and a reload.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_ssh_key_auth_legacy"
rm -rf "$work"
mkdir -p "$work/config.d"

pid=""
cleanup() {
    if [ -n "$pid" ]; then
        kill "$pid" 2>/dev/null
        wait "$pid" 2>/dev/null
    fi
    rm -rf "$work"
}
trap cleanup EXIT

ssh-keygen -q -t ed25519 -N '' -f "$work/id_ed25519"

cat > "$work/config.xml" <<EOF
<clickhouse>
    <logger>
        <level>information</level>
        <log>$work/server.log</log>
        <errorlog>$work/server.err.log</errorlog>
        <console>0</console>
    </logger>
    <listen_host>127.0.0.1</listen_host>
    <tcp_port>0</tcp_port>
    <config_reload_interval_ms>3600000</config_reload_interval_ms>
    <path>$work/data/</path>
    <tmp_path>$work/data/tmp/</tmp_path>
    <user_files_path>$work/data/user_files/</user_files_path>
    <users>
        <default>
            <password></password>
            <profile>default</profile>
            <quota>default</quota>
            <networks><ip>127.0.0.1</ip></networks>
        </default>
        <ssh_user>
            <ssh_keys>
                <ssh_key>
                    <type>ssh-ed25519</type>
                    <base64_key>$(awk '{print $2}' "$work/id_ed25519.pub")</base64_key>
                </ssh_key>
            </ssh_keys>
            <profile>default</profile>
            <quota>default</quota>
            <networks><ip>127.0.0.1</ip></networks>
        </ssh_user>
    </users>
    <profiles><default/></profiles>
    <quotas><default/></quotas>
</clickhouse>
EOF

echo '--- the server does not start with a regular expression that does not compile'
echo '<clickhouse><ssh_key_auth><accepted_hosts><host_regexp>[a-</host_regexp></accepted_hosts></ssh_key_auth></clickhouse>' \
    > "$work/config.d/ssh_key_auth.xml"
timeout 120 "$CLICKHOUSE_BINARY" server --config-file="$work/config.xml" > "$work/stdout.log" 2>&1
grep -m1 -o 'CANNOT_COMPILE_REGEXP' "$work/server.err.log"
rm -f "$work/server.log" "$work/server.err.log"

cat > "$work/config.d/ssh_key_auth.xml" <<'EOF'
<clickhouse>
    <ssh_key_auth>
        <allow_legacy_clients>false</allow_legacy_clients>
    </ssh_key_auth>
</clickhouse>
EOF

$CLICKHOUSE_BINARY server --config-file="$work/config.xml" > "$work/stdout.log" 2>&1 &
pid=$!

port=""
for _ in {1..1200}; do
    port=$(grep -oE 'Listening for native protocol \(tcp\): 127\.0\.0\.1:[0-9]+' "$work/server.log" 2>/dev/null | head -n1 | grep -oE '[0-9]+$')
    [ -n "$port" ] && break
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
done

if [ -z "$port" ]; then
    echo "The server did not start"
    grep -m1 -oE 'Code: [0-9]+\. DB::Exception: [^/]*' "$work/server.err.log" | sed 's/ *$//'
    exit 1
fi

for _ in {1..100}; do
    $CLICKHOUSE_CLIENT_BINARY --host 127.0.0.1 --port "$port" -q "SELECT 1" >/dev/null 2>&1 && break
    sleep 0.1
done

function run_peer()
{
    python3 "${CUR_DIR}/helpers/ssh_key_auth_peer.py" client 127.0.0.1 "$port" ssh_user "$work/id_ed25519" "$@"
}

function run_client()
{
    $CLICKHOUSE_CLIENT_BINARY --host 127.0.0.1 --port "$port" --user ssh_user --ssh-key-file "$work/id_ed25519" \
        --query "SELECT currentUser()"
}

function reload_config()
{
    $CLICKHOUSE_CLIENT_BINARY --host 127.0.0.1 --port "$port" -q "SYSTEM RELOAD CONFIG" 2>&1 \
        | grep -o -m1 -e 'CANNOT_COMPILE_REGEXP' -e 'UNKNOWN_ADDRESS_PATTERN_TYPE' -e 'UNKNOWN_ELEMENT_IN_CONFIG'
}

echo '--- a client that signs the legacy message is refused'
run_peer legacy legacy

echo '--- a client that signs the message with the host name logs in'
run_peer host host localhost

echo '--- the client binary logs in'
run_client

echo '--- a reload with a regular expression that does not compile, or with a misspelled entry, fails and keeps the configuration'
sed -i 's|<allow_legacy_clients>false</allow_legacy_clients>|<allow_legacy_clients>true</allow_legacy_clients><accepted_hosts><host_regexp>[a-</host_regexp></accepted_hosts>|' "$work/config.d/ssh_key_auth.xml"
reload_config
sed -i 's|<host_regexp>\[a-</host_regexp>|<host_regex>localhost</host_regex>|' "$work/config.d/ssh_key_auth.xml"
reload_config
sed -i 's|<host_regex>localhost</host_regex>|<host>localhost</host>|; s|allow_legacy_clients>|allow_legacy_client>|g' "$work/config.d/ssh_key_auth.xml"
reload_config
run_peer legacy legacy
run_client

echo '--- a client that signs the legacy message logs in after legacy clients are allowed again and the configuration is reloaded'
sed -i 's|<accepted_hosts><host>localhost</host></accepted_hosts>||; s|allow_legacy_client>|allow_legacy_clients>|g' "$work/config.d/ssh_key_auth.xml"
$CLICKHOUSE_CLIENT_BINARY --host 127.0.0.1 --port "$port" -q "SYSTEM RELOAD CONFIG"
# With `tcp_port` 0 the reload opens the native listener again, on another port.
for _ in {1..1200}; do
    [ "$(grep -cE 'Listening for native protocol \(tcp\): 127\.0\.0\.1:[0-9]+' "$work/server.log")" -ge 2 ] && break
    sleep 0.1
done
port=$(grep -oE 'Listening for native protocol \(tcp\): 127\.0\.0\.1:[0-9]+' "$work/server.log" | tail -n1 | grep -oE '[0-9]+$')
run_peer legacy legacy
