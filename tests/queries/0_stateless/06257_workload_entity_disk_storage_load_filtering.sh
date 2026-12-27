#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: starts a further server process, which the fast test image does not carry.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `workload_path` (docs/reference/settings/server-settings/settings/workload.mdx) names the directory
# from which the server reads back every `CREATE WORKLOAD` and `CREATE RESOURCE` definition when it
# starts. It writes one file per entity there, `workload_<escaped name>.sql` or
# `resource_<escaped name>.sql` (`WorkloadEntityDiskStorage::getFilePath`), so on startup only entries
# of that shape are definitions: a sub-directory, a file with another prefix and a file that does not
# end in `.sql` are skipped, a name that unescapes to the empty string is not a legal entity name
# (`checkUserEntityName` refuses it) and is skipped, and a file whose content does not parse is
# reported in the server log and skipped, so that one damaged definition does not keep the server
# down. The directory below holds one entry of each of those kinds next to three well formed
# definitions; `source = 'disk'` in `system.workloads` and `system.resources`
# (docs/reference/system-tables/workloads.mdx) then has to list exactly those three and nothing else.

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_workload_load"
rm -rf "$work" && mkdir -p "$work/workload/nested"
touch "$work/server.log"   # the waiting loop below reads the log from the first moment on

pid=""
cleanup() { [ -n "$pid" ] && kill "$pid" 2>/dev/null; wait 2>/dev/null; rm -rf "$work"; }
trap cleanup EXIT

# Entries that are not definitions. `nested` above is a directory; each name below would be an entity
# name if the entry were a definition, so none of them may turn up in the system tables. The content of
# every entry in this group is a well formed definition that the server would load and show, so only the
# name of the entry can keep it out: if a name filter stopped working, the entity would appear below.
echo "CREATE WORKLOAD wrong_suffix_workload IN \`all\`" > "$work/workload/workload_wrong_suffix.txt"
echo "CREATE RESOURCE wrong_suffix_resource (WRITE DISK default)" > "$work/workload/resource_wrong_suffix.txt"
echo "CREATE WORKLOAD wrong_prefix_workload IN \`all\`" > "$work/workload/entity_wrong_prefix.sql"
echo "CREATE WORKLOAD empty_name_workload IN \`all\`" > "$work/workload/workload_.sql"
echo "CREATE RESOURCE empty_name_resource (WRITE DISK default)" > "$work/workload/resource_.sql"
echo "CREATE WORKLOAD damaged_workload IN" > "$work/workload/workload_damaged.sql"
echo "CREATE RESOURCE damaged_resource (WRITE DISK" > "$work/workload/resource_damaged.sql"

# The three definitions, written exactly as the server itself stores them. `batch jobs` carries a
# space, which `escapeForFileName` writes as `%20` and the startup has to unescape again.
echo "CREATE WORKLOAD \`all\`" > "$work/workload/workload_all.sql"
echo "CREATE WORKLOAD \`batch jobs\` IN \`all\`" > "$work/workload/workload_batch%20jobs.sql"
echo "CREATE RESOURCE disk_write (WRITE DISK default)" > "$work/workload/resource_disk_write.sql"

# `<tcp_port>0</tcp_port>` leaves the port to the OS, so copies of this test do not collide on one.
cat > "$work/config.xml" <<EOF
<clickhouse>
    <logger><level>information</level><log>$work/server.log</log><errorlog>$work/server.err.log</errorlog><console>0</console></logger>
    <listen_host>127.0.0.1</listen_host>
    <tcp_port>0</tcp_port>
    <path>$work/data/</path><tmp_path>$work/data/tmp/</tmp_path><user_files_path>$work/data/user_files/</user_files_path>
    <workload_path>$work/workload/</workload_path>
    <users><default><password></password><profile>default</profile><quota>default</quota><networks><ip>127.0.0.1</ip></networks></default></users>
    <profiles><default/></profiles><quotas><default/></quotas>
</clickhouse>
EOF

$CLICKHOUSE_BINARY server --config-file="$work/config.xml" > "$work/stdout.log" 2>&1 &
pid=$!

port=$(python3 - "$work/server.log" <<'PYTHON'
import re, sys, time

LOG = sys.argv[1]           # the log of the server, which names the port the OS gave to the listener
STEP = 1.0 / 50             # between two reads of the log, which waits for the server to be up
deadline = time.time() + 120
while time.time() < deadline:
    log = open(LOG, "rb").read().decode("utf-8", "replace")
    found = re.search(r"Listening for native protocol \(tcp\): 127\.0\.0\.1:([0-9]+)", log)
    if found and "Ready for connections" in log:
        print(found.group(1))
        break
    time.sleep(STEP)
PYTHON
)

if [ -z "$port" ]; then
    echo "The server did not start"
    exit 1
fi

# The definitions that were loaded, and the entity names of the skipped entries, which are absent.
$CLICKHOUSE_CLIENT_BINARY --host 127.0.0.1 --port "$port" -q "
    SELECT name, parent, source FROM system.workloads WHERE source = 'disk' ORDER BY name;
    SELECT name, write_disks, unit, source FROM system.resources WHERE source = 'disk' ORDER BY name;
    SELECT count() FROM (SELECT name FROM system.workloads UNION ALL SELECT name FROM system.resources)
    WHERE name IN ('wrong_suffix_workload', 'wrong_suffix_resource', 'wrong_prefix_workload',
                   'empty_name_workload', 'empty_name_resource', 'damaged_workload', 'damaged_resource');
"
