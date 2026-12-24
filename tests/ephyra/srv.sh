#!/bin/bash
# srv.sh start|stop|restart|status|log N [lines]
#
# ClickHouse server number N for the Ephyra harnesses: HTTP 18100+N, TCP 19100+N, data in
# $EPHYRA_HOME/srv/N. Each harness owns one server, so a crash in one harness does not disturb the others.
# It listens on 127.0.0.1 and 127.0.0.2, so `remote('127.0.0.{1,2}:<tcp>', ...)` and the `two_shards`
# cluster reach the same server through the network code path, and the `one_shard_two_replicas`
# cluster is a valid parallel replicas cluster for any table (both replicas read the same data).
#
# Environment:
#   EPHYRA_HOME            working directory (default ~/ephyra-ch)
#   CLICKHOUSE_BIN         the binary under test (default $EPHYRA_HOME/bin/clickhouse)
#   EPHYRA_SERVER_MEMORY   max_server_memory_usage in bytes (default 2.5 GB)
#   EPHYRA_CONFIG_D        a directory of extra config.d files to add to every server (optional)
#
# `log` prints the lines of a crash or a sanitizer report only: a LOGICAL_ERROR is an exception the
# harness sees in the query result.
set -u
cmd=$1; n=$2
B=${EPHYRA_HOME:-$HOME/ephyra-ch}; D=$B/srv/$n; HTTP=$((18100+n)); TCP=$((19100+n)); CH=${CLICKHOUSE_BIN:-$B/bin/clickhouse}
MEM=${EPHYRA_SERVER_MEMORY:-2500000000}
mkdir -p "$D/config.d"
cat > "$D/config.xml" <<XML
<clickhouse>
  <logger><level>information</level><log>$D/server.log</log><errorlog>$D/server.err.log</errorlog><size>200M</size><count>2</count></logger>
  <http_port>$HTTP</http_port><tcp_port>$TCP</tcp_port><listen_host>127.0.0.1</listen_host><listen_host>127.0.0.2</listen_host>
  <path>$D/data/</path><tmp_path>$D/tmp/</tmp_path><user_files_path>$D/user_files/</user_files_path>
  <format_schema_path>$D/format_schemas/</format_schema_path>
  <max_server_memory_usage>$MEM</max_server_memory_usage>
  <mark_cache_size>268435456</mark_cache_size>
  <max_thread_pool_size>2000</max_thread_pool_size>
  <users_config>$D/users.xml</users_config>
  <remote_servers><two_shards><shard><replica><host>127.0.0.1</host><port>$TCP</port></replica></shard><shard><replica><host>127.0.0.2</host><port>$TCP</port></replica></shard></two_shards><one_shard_two_replicas><secret>ephyra</secret><shard><replica><host>127.0.0.1</host><port>$TCP</port></replica><replica><host>127.0.0.2</host><port>$TCP</port></replica></shard></one_shard_two_replicas></remote_servers>
  <query_log><database>system</database><table>query_log</table><flush_interval_milliseconds>2000</flush_interval_milliseconds></query_log>
  <text_log remove="1"/><trace_log remove="1"/><metric_log remove="1"/><asynchronous_metric_log remove="1"/><part_log remove="1"/>
</clickhouse>
XML
cat > "$D/users.xml" <<XML
<clickhouse><profiles><default><max_threads>4</max_threads><max_memory_usage>1500000000</max_memory_usage><max_execution_time>30</max_execution_time></default></profiles>
<users><default><password></password><networks><ip>::/0</ip></networks><profile>default</profile><quota>default</quota><access_management>1</access_management></default></users>
<quotas><default/></quotas></clickhouse>
XML
if [ -n "${EPHYRA_CONFIG_D:-}" ] && [ -d "$EPHYRA_CONFIG_D" ]; then
    cp "$EPHYRA_CONFIG_D"/*.xml "$D/config.d/" 2>/dev/null
fi
pidf=$D/pid
alive() { curl -s -m 3 "http://127.0.0.1:$HTTP/ping" >/dev/null; }
case $cmd in
  start) alive && { echo "server $n already up"; exit 0; }
         nohup "$CH" server --config-file="$D/config.xml" --pid-file="$pidf" >>"$D/stdout.log" 2>&1 &
         for _ in $(seq 120); do alive && { echo "server $n up on http $HTTP"; exit 0; }; sleep 0.5; done
         echo "server $n failed to start"; tail -20 "$D/server.err.log"; exit 1;;
  stop) [ -f "$pidf" ] || exit 0; p=$(cat "$pidf"); kill "$p" 2>/dev/null
        for _ in $(seq 120); do kill -0 "$p" 2>/dev/null || exit 0; sleep 0.5; done
        kill -9 "$p" 2>/dev/null; sleep 1; true;;
  restart) "$0" stop "$n"; "$0" start "$n";;
  status) alive && echo up || echo down;;
  log) grep -h -E "Received signal|<Fatal>|Terminate called|ERROR: AddressSanitizer|ERROR: LeakSanitizer|runtime error:|WARNING: ThreadSanitizer|WARNING: MemorySanitizer" "$D/server.err.log" "$D/stdout.log" 2>/dev/null | tail -"${3:-20}";;
  *) echo "usage: $0 start|stop|restart|status|log N [lines]"; exit 2;;
esac
