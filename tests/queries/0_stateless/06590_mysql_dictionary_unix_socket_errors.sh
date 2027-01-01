#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the MySQL integration is not built in the fast test.

# A MySQL dictionary source can name a Unix socket: "MySQL can be connected to on a local host via
# sockets. To do this, set `host` to `localhost` and `socket`." (the documentation of the source in
# src/Dictionaries/MySQLDictionarySource.cpp). Only a dictionary defined in a server configuration
# file may set it, because `remote_url_allow_hosts` checks `host` and `port` but not the path of the
# socket, so a `CREATE DICTIONARY` query that sets it is rejected (05229_mysql_dictionary_socket).
# This test starts a server of its own with three such dictionaries, none of which has a MySQL server
# on its socket: an absent path, a path longer than `sockaddr_un.sun_path`, and a name in the abstract
# namespace of Linux (the `@name` form). Each of them fails to load, and the server stays up.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_mysql_socket"
rm -rf "$work"
mkdir -p "$work/config.d"

pid=""
cleanup() {
    [ -n "$pid" ] && kill "$pid" 2>/dev/null
    wait 2>/dev/null
    rm -rf "$work"
}
trap cleanup EXIT

cat > "$work/config.xml" <<EOF
<clickhouse>
    <logger>
        <level>information</level>
        <log>$work/server.log</log>
        <errorlog>$work/server.err.log</errorlog>
        <console>1</console>
    </logger>
    <listen_host>127.0.0.1</listen_host>
    <!-- Any free port: only this test connects to this server. -->
    <tcp_port>0</tcp_port>
    <path>$work/data/</path>
    <tmp_path>$work/data/tmp/</tmp_path>
    <user_files_path>$work/data/user_files/</user_files_path>
    <dictionaries_config>config.d/*_dictionary.xml</dictionaries_config>
    <dictionaries_lazy_load>1</dictionaries_lazy_load>
    <users><default><password></password><profile>default</profile><quota>default</quota></default></users>
    <profiles><default/></profiles>
    <quotas><default/></quotas>
</clickhouse>
EOF

# A dictionary named $1 whose source is the Unix socket $2.
dictionary() {
    cat >> "$work/config.d/socket_dictionary.xml" <<EOF
    <dictionary>
        <name>$1</name>
        <structure>
            <id><name>id</name></id>
            <attribute><name>v</name><type>String</type><null_value/></attribute>
        </structure>
        <source><mysql>
            <host>localhost</host>
            <socket>$2</socket>
            <user>u</user><password>p</password><db>d</db><table>t</table>
        </mysql></source>
        <layout><flat/></layout>
        <lifetime>0</lifetime>
    </dictionary>
EOF
}

echo '<clickhouse>' > "$work/config.d/socket_dictionary.xml"
dictionary d_absent '/nonexistent/mysql.sock'
# `sockaddr_un.sun_path` holds 108 characters, and this path is longer.
dictionary d_too_long "/nonexistent/$(rep s 120).sock"
dictionary d_abstract "@absent_${CLICKHOUSE_DATABASE}"
echo '</clickhouse>' >> "$work/config.d/socket_dictionary.xml"

# The server picks a free port and prints it to its console, which is this pipe: `grep` waits for the
# line with no poll of its own, and ends when the line comes or when the server exits.
mkfifo "$work/console"
$CLICKHOUSE_BINARY server --config-file="$work/config.xml" > "$work/console" 2>&1 &
pid=$!
exec 3< "$work/console"
port=$(timeout 60 grep -m1 -oE 'native protocol \(tcp\): 127\.0\.0\.1:[0-9]+' <&3 | grep -oE '[0-9]+$')
# Nothing else reads the pipe, while the server goes on writing its log to it as well as to its file.
cat <&3 > /dev/null &

if [ -z "$port" ]; then
    echo "the server did not start"
    exit 1
fi

for name in d_absent d_too_long d_abstract; do
    echo -n "$name "
    $CLICKHOUSE_CLIENT_BINARY --host 127.0.0.1 --port "$port" -q "SYSTEM RELOAD DICTIONARY $name" 2>&1 |
        { grep -o -m1 ALL_CONNECTION_TRIES_FAILED || echo 'loaded, or another error'; }
done

# A dictionary that failed to load gets a retry backoff from `ExternalLoader::calculateNextUpdateTime`,
# and while such a retry runs `status` is `FAILED_AND_RELOADING` instead of `FAILED`. Both of them say
# that the dictionary is not loaded, so the assertion is on the prefix, which a load never reaches.
$CLICKHOUSE_CLIENT_BINARY --host 127.0.0.1 --port "$port" -q "
    SELECT name, toString(status) LIKE 'FAILED%' FROM system.dictionaries ORDER BY name;
    SELECT 'the server is up', count() FROM system.one"
