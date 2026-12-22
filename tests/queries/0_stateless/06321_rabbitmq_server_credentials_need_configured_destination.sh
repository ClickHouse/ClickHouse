#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the RabbitMQ engine is not built in the fast test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The username and the password of the `<rabbitmq>` section of the server configuration are sent only to a destination
# that a named collection of the server configuration stores. The fake broker listens on two ports, A and B. It appends
# the login of every connection to the file `a` or `b` and closes the connection, so the client fails right after it.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"

python3 - "$dir" <<'EOF' &
import os, socket, struct, sys, threading

directory = sys.argv[1]

def long_string(value):
    return struct.pack('>I', len(value)) + value

# Connection.Start (class 10, method 10) of AMQP 0-9-1: version 0.9, no server properties, the PLAIN mechanism.
payload = struct.pack('>HH', 10, 10) + b'\x00\x09' + long_string(b'') + long_string(b'PLAIN') + long_string(b'en_US')
start = b'\x01\x00\x00' + struct.pack('>I', len(payload)) + payload + b'\xce'

def read_exact(connection, size):
    data = b''
    while len(data) < size:
        chunk = connection.recv(size - len(data))
        if not chunk:
            break
        data += chunk
    return data

def serve(connection, name):
    connection.settimeout(10)
    try:
        read_exact(connection, 8)
        connection.sendall(start)
        header = read_exact(connection, 7)
        body = read_exact(connection, struct.unpack('>I', header[3:7])[0] + 1) if len(header) == 7 else b''
        with open(os.path.join(directory, name), 'ab') as f:
            f.write(header + body)
    except Exception:
        pass
    connection.close()

def accept(name, listener):
    while True:
        connection, _ = listener.accept()
        threading.Thread(target=serve, args=(connection, name), daemon=True).start()

listeners = {}
for name in ('a', 'b'):
    listeners[name] = socket.socket()
    listeners[name].bind(('127.0.0.1', 0))
    listeners[name].listen()
with open(os.path.join(directory, 'ports.tmp'), 'w') as f:
    f.write(' '.join(str(listeners[name].getsockname()[1]) for name in ('a', 'b')))
os.rename(os.path.join(directory, 'ports.tmp'), os.path.join(directory, 'ports'))
threading.Thread(target=accept, args=('b', listeners['b']), daemon=True).start()
accept('a', listeners['a'])
EOF
broker_pid=$!

cleanup()
{
    kill "$broker_pid" 2>/dev/null
    wait "$broker_pid" 2>/dev/null
    rm -rf "$dir"
}
trap cleanup EXIT

for _ in $(seq 1 300)
do
    [ -s "$dir/ports" ] && break
    sleep 0.1
done
read -r port_a port_b < "$dir/ports"

# Overriding the destination of a collection needs `SHOW NAMED COLLECTIONS SECRETS`.
cat > "$dir/users.xml" <<EOF
<clickhouse>
    <profiles><default></default></profiles>
    <users>
        <default>
            <password></password>
            <networks><ip>::/0</ip></networks>
            <profile>default</profile>
            <quota>default</quota>
            <named_collection_control>1</named_collection_control>
            <show_named_collections_secrets>1</show_named_collections_secrets>
        </default>
    </users>
    <quotas><default></default></quotas>
</clickhouse>
EOF

cat > "$dir/config.xml" <<EOF
<clickhouse>
    <users_config>users.xml</users_config>
    <rabbitmq>
        <username>server_user</username>
        <password>server_secret</password>
    </rabbitmq>
    <named_collections>
        <cfg_a>
            <rabbitmq_host_port>127.0.0.1:${port_a}</rabbitmq_host_port>
            <rabbitmq_exchange_name>e</rabbitmq_exchange_name>
            <rabbitmq_format>JSONEachRow</rabbitmq_format>
        </cfg_a>
    </named_collections>
</clickhouse>
EOF

b="rabbitmq_host_port = '127.0.0.1:${port_b}'"
common="rabbitmq_exchange_name = 'e', rabbitmq_format = 'JSONEachRow'"
fragment='are used only when `rabbitmq_host_port` comes from a named collection defined in the server configuration'

# Prints whether the definition was refused for its missing credentials, and which broker got the server password.
check()
{
    : > "$dir/a"
    : > "$dir/b"
    local output refused=0 got_a=0 got_b=0
    output=$(${CLICKHOUSE_LOCAL} --config-file "$dir/config.xml" -m -q "$2" 2>&1)
    grep -qF "$fragment" <<< "$output" && refused=1
    grep -qa server_secret "$dir/a" && got_a=1
    grep -qa server_secret "$dir/b" && got_b=1
    echo "$1 refused=$refused a=$got_a b=$got_b"
}

check plain "CREATE TABLE t (x UInt64) ENGINE = RabbitMQ SETTINGS $b, $common"
check only_username "CREATE TABLE t (x UInt64) ENGINE = RabbitMQ SETTINGS $b, rabbitmq_username = 'table_user', $common"
check empty_password "CREATE TABLE t (x UInt64) ENGINE = RabbitMQ SETTINGS $b, rabbitmq_username = 'table_user', rabbitmq_password = '', $common"
check table_credentials "CREATE TABLE t (x UInt64) ENGINE = RabbitMQ SETTINGS $b, rabbitmq_username = 'table_user', rabbitmq_password = 'table_secret', $common"
check attach_full_definition "ATTACH TABLE t UUID '00000000-0000-0000-0000-000000000001' (x UInt64) ENGINE = RabbitMQ SETTINGS $b, $common"
check sql_collection "CREATE NAMED COLLECTION sql_b AS $b, $common; CREATE TABLE t (x UInt64) ENGINE = RabbitMQ(sql_b)"
check config_collection "CREATE TABLE t (x UInt64) ENGINE = RabbitMQ(cfg_a)"
check override_argument "CREATE TABLE t (x UInt64) ENGINE = RabbitMQ(cfg_a, $b)"
check override_indexed "CREATE TABLE t (x UInt64) ENGINE = RabbitMQ(cfg_a, \`rabbitmq_host_port[0]\` = '127.0.0.1:${port_b}')"
check override_settings "CREATE TABLE t (x UInt64) ENGINE = RabbitMQ(cfg_a) SETTINGS $b"
check same_value "CREATE TABLE t (x UInt64) ENGINE = RabbitMQ(cfg_a) SETTINGS rabbitmq_host_port = '127.0.0.1:${port_a}'"

# A stored definition that relied on the server credentials still loads, without them.
mkdir -p "$dir/data/metadata/legacy"
echo "ATTACH DATABASE legacy ENGINE = Ordinary" > "$dir/data/metadata/legacy.sql"
echo "ATTACH TABLE stored (x UInt64) ENGINE = RabbitMQ SETTINGS $b, $common" > "$dir/data/metadata/legacy/stored.sql"
: > "$dir/b"
loaded=$(${CLICKHOUSE_LOCAL} --config-file "$dir/config.xml" --path "$dir/data" -q "SELECT count() FROM system.tables WHERE database = 'legacy'" 2>&1)
got_b=0
grep -qa server_secret "$dir/b" && got_b=1
echo "stored loaded=$loaded b=$got_b"
