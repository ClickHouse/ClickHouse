#!/usr/bin/env bash
# Tags: no-fasttest
#       no-fasttest: needs the `DataLakeCatalog` database engine.

# With `enable_table_namespaces` the name `a.b` can also mean the table `a.b` of the current data lake database.
# A user without any right on either reading gets the denial of `a.b`, and the catalog is not asked.
# https://github.com/ClickHouse/ClickHouse/issues/137026

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

lake="${CLICKHOUSE_DATABASE}_lake"
hid="${CLICKHOUSE_DATABASE}_hid"
absent_db="${CLICKHOUSE_DATABASE}_nodb"
u_none="u_none_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_show="u_show_${CLICKHOUSE_TEST_UNIQUE_NAME}"
port_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
requests_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.requests"
rm -f "$port_file"
: > "$requests_file"

# A catalog without tables. It writes down the requests for tables.
python3 - "$port_file" "$requests_file" <<'PYEOF' &
import json
import os
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        path = urlsplit(self.path).path
        if "/tables/" in path:
            with open(sys.argv[2], "a") as f:
                f.write(path + "\n")
        if not path.endswith("/config"):
            return self.send_error(404)
        body = json.dumps({"defaults": {}, "overrides": {}}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_HEAD = do_GET

    def log_message(self, *args):
        pass


server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
with open(sys.argv[1] + ".tmp", "w") as f:
    f.write(str(server.server_address[1]))
os.replace(sys.argv[1] + ".tmp", sys.argv[1])
server.serve_forever()
PYEOF
catalog_pid=$!

function cleanup()
{
    kill $catalog_pid 2>/dev/null
    wait $catalog_pid 2>/dev/null
    rm -f "$port_file" "$requests_file"
    ${CLICKHOUSE_CLIENT} -mq "
        DROP TABLE IF EXISTS dist;
        DROP DATABASE IF EXISTS $lake;
        DROP DATABASE IF EXISTS $hid;
        DROP USER IF EXISTS $u_none, $u_show;
    "
}
trap cleanup EXIT

for _ in {1..300}
do
    [[ -s "$port_file" ]] && break
    sleep 0.1
done

${CLICKHOUSE_CLIENT} --allow_database_iceberg 1 -mq "
    DROP DATABASE IF EXISTS $lake;
    DROP DATABASE IF EXISTS $hid;
    DROP USER IF EXISTS $u_none, $u_show;
    CREATE DATABASE $lake ENGINE = DataLakeCatalog('http://127.0.0.1:$(cat "$port_file")/v1') SETTINGS catalog_type = 'rest', warehouse = 'wh';
    CREATE DATABASE $hid;
    CREATE TABLE $hid.hid_table (x UInt8) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE $hid.hid_set (x UInt8) ENGINE = Set;
    CREATE USER $u_none, $u_show IDENTIFIED WITH no_password;
    GRANT SHOW TABLES ON $lake.* TO $u_show;
    CREATE TABLE dist (x UInt8) ENGINE = Distributed('test_shard_localhost', '$lake', 'ns.some_table');
    GRANT SELECT ON dist TO $u_none;
"

function select_from()
{
    local user=$1 name
    for name in "$hid.hid_table" "$hid.hid_set" "$hid.absent_table" "$absent_db.hid_table"
    do
        ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL/database=$CLICKHOUSE_DATABASE/database=$lake}&user=$user&enable_table_namespaces=1" -d "SELECT * FROM $name" \
            | sed -E "s/ \(version .*//; s/DB::Exception: //; s/$user/{user}/; s/${name%.*}/{db}/g; s/${name#*.}/{table}/g"
    done | uniq -c | sed 's/^ *//'
    echo "requests to the catalog: $(sort -u "$requests_file" | wc -l)"
}

echo "-- No right on either reading"
select_from "$u_none"
echo "-- An ordered read of a Distributed table over the data lake database"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=$u_none&prefer_localhost_replica=1" -d "SELECT x FROM dist ORDER BY x" | grep -o 'grant SELECT ON .*(ACCESS_DENIED)'
echo "requests to the catalog: $(sort -u "$requests_file" | wc -l)"
echo "-- A right to see the tables of the data lake database: the catalog is asked, the other reading stays hidden"
select_from "$u_show"
