#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: an S3 Tables catalog needs the USE_AVRO, USE_SSL and USE_AWS_S3 build options, and python3.

# The work of a `DataLakeCatalog` database with `catalog_type = 's3tables'` on tables that exist:
# - the listing of the tables of all namespaces;
# - the read of a table, which uses the table metadata of the catalog response, so it requests nothing from the
#   storage; that table metadata is validated like a metadata file;
# - the read of a table with `snapshot_loading_mode = 'refs'`, which reads the metadata file that the catalog
#   names: the storage requests go to the endpoint of the database, with the credentials that the catalog gives
#   for the table, or else with the credentials of the catalog itself;
# - the drop of a table, which S3 Tables allows only together with the data.
# A mock stands in for the catalog and for the storage. The tables have no rows, so a read needs only the
# metadata file of the table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_s3tables"
PORT_FIFO="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"
rm -f "$PORT_FIFO"
mkfifo "$PORT_FIFO"

# The second argument makes the table UUIDs unique for a test run, so that no run reads a metadata file from
# the cache of another run.
# `GET /log` returns the drops that the catalog received and the distinct storage requests.
python3 -u -c "
import json, re, sys, threading, uuid
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlsplit

SIGNED = re.compile(r'^AWS4-HMAC-SHA256 Credential=([^/]+)/[0-9]{8}/[^/]+/([a-z0-9]+)/aws4_request,')
lock = threading.Lock()
drops = []
storage_requests = set()

# As in S3 Tables, each table has a bucket of its own, and the table is at the root of the bucket.
def bucket(name):
    return name.replace('_', '-') + '--table-s3'

def metadata(name):
    return {
        'format-version': 2, 'table-uuid': str(uuid.uuid5(uuid.NAMESPACE_URL, sys.argv[2] + name)),
        'location': 's3://' + bucket(name),
        'last-sequence-number': 0, 'last-updated-ms': 1700000000000, 'last-column-id': 1,
        'current-schema-id': 0,
        'schemas': [{'type': 'struct', 'schema-id': 0, 'fields': [{'id': 1, 'name': 'x', 'required': False, 'type': 'long'}]}],
        'default-spec-id': 0, 'partition-specs': [{'spec-id': 0, 'fields': []}], 'last-partition-id': 999,
        'default-sort-order-id': 0, 'sort-orders': [{'order-id': 0, 'fields': []}],
        'properties': {}, 'current-snapshot-id': -1, 'snapshots': [], 'snapshot-log': [], 'metadata-log': [], 'refs': {}}

# The value is the answer of the catalog to the drop of the table.
tables = {('ns1', 't_iam'): None, ('ns1', 't_vended'): None, ('ns1', 't_partial'): None,
          ('ns2', 't_drop'): 204, ('ns2', 't_gone'): 404, ('ns2', 't_locked'): 403}
# The catalog gives storage credentials for this table only.
vended = {'t_vended': {'s3.access-key-id': 'vended_key', 's3.secret-access-key': 'vended_secret', 's3.session-token': 'vended_token'}}

class Handler(BaseHTTPRequestHandler):
    def reply(self, code, obj=None, raw=None):
        body = raw if raw is not None else (json.dumps(obj).encode() if obj is not None else b'')
        self.send_response(code)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        if self.command != 'HEAD':
            self.wfile.write(body)

    def handle_request(self):
        url = urlsplit(self.path)
        parts = url.path.strip('/').split('/')
        if parts == ['log']:
            with lock:
                return self.reply(200, {'drops': drops, 'storage_requests': sorted(storage_requests)})
        signed = SIGNED.match(self.headers.get('Authorization') or '')
        key, service = signed.groups() if signed else ('none', 'none')

        if parts[0].endswith('--table-s3'):
            # The storage. The metadata file is the only object of a table.
            with lock:
                storage_requests.add('%s, access key %s, session token %s' % (url.path, key, self.headers.get('x-amz-security-token', 'none')))
                names = [name for _, name in tables if bucket(name) == parts[0]]
            if names and parts[1:] == ['metadata', 'v1.metadata.json']:
                return self.reply(200, raw=json.dumps(metadata(names[0])).encode())
            return self.reply(404, raw=b'<Error><Code>NoSuchKey</Code><Message>No such key</Message></Error>')

        # The catalog. The signature itself is the subject of test 05509_s3tables_catalog_sigv4_signed_headers.
        if key != 'catalog_key' or service != 's3tables' or parts[0] != 'v1':
            return self.reply(401, {})
        if parts == ['v1', 'config']:
            return self.reply(200, {'defaults': {}, 'overrides': {}})
        with lock:
            if parts == ['v1', 'wh', 'namespaces']:
                return self.reply(200, {'namespaces': [['ns1'], ['ns2']]})
            if len(parts) == 5 and parts[:3] == ['v1', 'wh', 'namespaces'] and parts[4] == 'tables':
                return self.reply(200, {'identifiers': [{'namespace': [ns], 'name': name} for ns, name in sorted(tables) if ns == parts[3]]})
            if len(parts) == 6 and parts[:3] == ['v1', 'wh', 'namespaces'] and parts[4] == 'tables' and (parts[3], parts[5]) in tables:
                table = (parts[3], parts[5])
                if self.command == 'DELETE':
                    drops.append('%s.%s?%s -> %d' % (table[0], table[1], url.query, tables[table]))
                    # Table t_gone looks like a table that another client dropped a moment ago.
                    code = tables[table]
                    if code != 403:
                        del tables[table]
                    return self.reply(code)
                table_metadata = metadata(table[1])
                # The catalog leaves out a field that the Iceberg spec requires, while the metadata file has it.
                if table[1] == 't_partial':
                    del table_metadata['last-updated-ms']
                answer = {'metadata-location': 's3://%s/metadata/v1.metadata.json' % bucket(table[1]), 'metadata': table_metadata}
                if table[1] in vended:
                    answer['config'] = vended[table[1]]
                return self.reply(200, answer)
        self.reply(404, {'error': {'message': 'Not found', 'type': 'NoSuchTableException', 'code': 404}})

    do_GET = do_HEAD = do_DELETE = handle_request

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
with open(sys.argv[1], 'w') as f:
    f.write(str(server.server_address[1]) + '\n')
server.serve_forever()
" "$PORT_FIFO" "${CLICKHOUSE_DATABASE}" &
MOCK_PID=$!

cleanup() {
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${DB}" 2>/dev/null
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${DB}_aws" 2>/dev/null
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${DB}_refs" 2>/dev/null
    kill "$MOCK_PID" 2>/dev/null
    rm -f "$PORT_FIFO"
}
trap cleanup EXIT

# Reading the FIFO is the handshake with the mock: it writes the port only after its socket is bound.
read -r -t 60 PORT < "$PORT_FIFO"

# Prints one list of what the mock received, each entry after the given title.
mock_log() {
    ${CLICKHOUSE_CURL} -s "http://127.0.0.1:${PORT}/log" | python3 -c "
import json, sys
for request in json.load(sys.stdin)['$1']:
    print('$2:', request)
"
}

CATALOG="ENGINE = DataLakeCatalog('http://127.0.0.1:${PORT}/v1')
    SETTINGS catalog_type = 's3tables', region = 'us-east-1', warehouse = 'wh',
             aws_access_key_id = 'catalog_key', aws_secret_access_key = 'catalog_secret'"
${CLICKHOUSE_CLIENT} --allow_database_iceberg=1 --query "CREATE DATABASE ${DB} ${CATALOG}, storage_endpoint = 'http://127.0.0.1:${PORT}'"
${CLICKHOUSE_CLIENT} --allow_database_iceberg=1 --query "CREATE DATABASE ${DB}_aws ${CATALOG}"
${CLICKHOUSE_CLIENT} --allow_database_iceberg=1 --query \
    "CREATE DATABASE ${DB}_refs ${CATALOG}, storage_endpoint = 'http://127.0.0.1:${PORT}', snapshot_loading_mode = 'refs'"

echo "-- listed tables"
${CLICKHOUSE_CLIENT} --query "SHOW TABLES FROM ${DB}" | sort

echo "-- the storage endpoint of a table is the setting of the database, or else the endpoint of the region"
for db in "${DB}" "${DB}_aws"; do
    ${CLICKHOUSE_CLIENT} --query "SHOW CREATE TABLE ${db}.\`ns1.t_iam\` FORMAT TSVRaw" | sed -e "s/${DB}/db/" -e "s/:${PORT}/:PORT/"
done

# The storage requests are printed here, before the drops: with parallel replicas a table is a cluster storage,
# and `DROP TABLE` then also reads the storage of the table that it drops.
echo "-- read"
for name in t_iam t_vended; do
    ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${DB}.\`ns1.${name}\`"
done
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${DB}.\`ns1.t_partial\`" 2>&1 \
    | grep -o -m1 -E 'ICEBERG_SPECIFICATION_VIOLATION|^[0-9]+$'
${CLICKHOUSE_CURL} -s "http://127.0.0.1:${PORT}/log" \
    | python3 -c "import json, sys; print('storage requests:', len(json.load(sys.stdin)['storage_requests']))"

echo "-- read with snapshot_loading_mode = 'refs', which reads the metadata file"
for name in t_iam t_vended; do
    ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${DB}_refs.\`ns1.${name}\`"
done
mock_log storage_requests "storage request"

echo "-- a drop that keeps the data is refused"
${CLICKHOUSE_CLIENT} --query "DROP TABLE ${DB}.\`ns2.t_drop\`" 2>&1 | grep -o -m1 'SUPPORT_IS_DISABLED'

echo "-- a drop with the data; a table that is gone at that moment counts as dropped; other refusals are errors"
for name in t_drop t_gone t_locked; do
    error=$(${CLICKHOUSE_CLIENT} --iceberg_delete_data_on_drop=1 --query "DROP TABLE ${DB}.\`ns2.${name}\`" 2>&1 \
        | grep -o -m1 'Failed to drop table')
    echo "${name}: ${error:-dropped}"
done
${CLICKHOUSE_CLIENT} --query "SHOW TABLES FROM ${DB}" | sort
mock_log drops "drop request"
