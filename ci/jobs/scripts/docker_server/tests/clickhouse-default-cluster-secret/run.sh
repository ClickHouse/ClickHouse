#!/bin/bash
# The stock `default` cluster connects to its replica as `default` without a password. With CLICKHOUSE_PASSWORD
# or a CLICKHOUSE_USER other than `default` the entrypoint replaces that user, so it gives the cluster a random secret
# instead, also when the configuration is persisted. A cluster with its own credentials, with other shards, with attributes
# or from an include is left as configured.
set -eo pipefail

dir="$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")"
source "$dir/../lib.sh"

image="$1"

volume="$(docker volume create)"
data_volume="$(docker volume create)"
cid=
trap '[ $? -eq 0 ] || [ -z "$cid" ] || dumpServerLogs "$cid"; [ -z "$cid" ] || docker rm -vf "$cid" > /dev/null; docker volume rm -f "$volume" "$data_volume" > /dev/null' EXIT

user=default
password=

ready() {
  docker exec "$cid" clickhouse-client --user "$user" --password "$password" --query 'SELECT 1'
}

# The profiles of the user that runs the remote part of a query over the `default` cluster: `currentUser()` there is
# the user of the query.
clusterProfiles() {
  docker exec "$cid" clickhouse-client --user "$user" --password "$password" \
    --query "SELECT * FROM cluster('default', view(SELECT defaultProfiles())) SETTINGS prefer_localhost_replica = 0"
}

# The secret the configuration gives the `default` cluster, empty without one.
clusterSecret() {
  docker exec "$cid" clickhouse extract-from-config --config-file /etc/clickhouse-server/config.xml \
    --key=remote_servers.default.secret --try
}

# Start the server with the docker arguments ($1) and wait until it accepts the connections of `$user`.
start() {
  local docker_args="$1"
  # shellcheck disable=SC2086 # `docker_args` is a list of options.
  cid="$(docker run -d $docker_args --name "$(cname)" "$image")"
  # shellcheck source=../../../../../tmp/docker-library/official-images/test/retry.sh
  . "$TESTS_LIB_DIR/retry.sh" \
    --cid "$cid" \
    --image "$image" \
    --tries "$CLICKHOUSE_TEST_TRIES" \
    --sleep "$CLICKHOUSE_TEST_SLEEP" \
    ready
}

stop() {
  docker rm -vf "$cid" > /dev/null
  cid=
}

# A password, then another one on the same configuration, then the persisted users without the setup, and without any variable,
# also when only SQL users are left.
persisted="-v $volume:/etc/clickhouse-server -v $data_volume:/var/lib/clickhouse"
password=p1
start "$persisted -e CLICKHOUSE_PASSWORD=$password -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1"
[ "$(clusterProfiles)" = "['default']" ]
secret1="$(clusterSecret)"
[[ "$secret1" =~ ^[0-9a-f]{64}$ ]]
stop

password=p2
start "$persisted -e CLICKHOUSE_PASSWORD=$password -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1"
[ "$(clusterProfiles)" = "['default']" ]
secret2="$(clusterSecret)"
[[ "$secret2" =~ ^[0-9a-f]{64}$ ]]
[ "$secret2" != "$secret1" ]
stop

start "$persisted -e CLICKHOUSE_SKIP_USER_SETUP=1"
[ "$(clusterProfiles)" = "['default']" ]
secret3="$(clusterSecret)"
[[ "$secret3" =~ ^[0-9a-f]{64}$ ]]
[ "$secret3" != "$secret2" ]
stop

start "$persisted"
[ "$(clusterProfiles)" = "['default']" ]
secret4="$(clusterSecret)"
[[ "$secret4" =~ ^[0-9a-f]{64}$ ]]
[ "$secret4" != "$secret3" ]
docker exec "$cid" clickhouse-client --password "$password" --query "CREATE SETTINGS PROFILE sql_profile"
docker exec "$cid" clickhouse-client --password "$password" --query "CREATE USER sql_user IDENTIFIED BY 'p3' SETTINGS PROFILE sql_profile"
docker exec "$cid" clickhouse-client --password "$password" --query "GRANT SELECT, CREATE TEMPORARY TABLE, REMOTE ON *.* TO sql_user"
stop

user=sql_user
password=p3
start "$persisted -v $dir/sql-users.xml:/etc/clickhouse-server/config.d/sql-users.xml:ro"
[ "$(clusterProfiles)" = "['sql_profile']" ]
secret5="$(clusterSecret)"
[[ "$secret5" =~ ^[0-9a-f]{64}$ ]]
[ "$secret5" != "$secret4" ]
stop
user=default

# The cluster connects as its own user: with a secret, the remote part would run as the user of the query instead.
password=p
start "-v $dir/reader.xml:/etc/clickhouse-server/users.d/reader.xml:ro -v $dir/cluster.xml:/etc/clickhouse-server/config.d/cluster.xml:ro -e CLICKHOUSE_PASSWORD=$password"
[ "$(clusterProfiles)" = "['reader_profile']" ]
stop

# A second shard under another element name, which the server reads as a shard too.
password=p
start "-v $dir/two-shards.xml:/etc/clickhouse-server/config.d/two-shards.xml:ro -e CLICKHOUSE_PASSWORD=$password"
[ "$(docker exec "$cid" clickhouse-client --user "$user" --password "$password" --query "SELECT count() FROM system.clusters WHERE cluster = 'default'")" = 2 ]
[ -z "$(clusterSecret)" ]
stop

# A secret merged into these clusters would replace or duplicate them: they come from an include file or from an
# environment variable, or the `default` cluster has an attribute.
password=p
replica() { echo "<shard><replica><host>$1</host><port>9000</port></replica></shard>"; }
for docker_args in \
  "-v $dir/clusters.xml:/etc/clickhouse-server/config.d/clusters.xml:ro" \
  "-v $dir/config-include-from-env.xml:/etc/clickhouse-server/config.xml:ro -e CLUSTERS=<default>$(replica localhost)</default><production>$(replica 192.0.2.1)</production>" \
  "-v $dir/cluster-attribute.xml:/etc/clickhouse-server/config.d/cluster-attribute.xml:ro"
do
  start "$docker_args -e CLICKHOUSE_PASSWORD=$password"
  [ "$(docker exec "$cid" clickhouse-client --user "$user" --password "$password" --query "SELECT arraySort(groupArray((cluster, host_name))) FROM system.clusters")" = "[('default','localhost'),('production','192.0.2.1')]" ]
  [ -z "$(clusterSecret)" ]
  stop
done

# A user other than `default` without a password.
user=u
password=
start "-e CLICKHOUSE_USER=$user"
[ "$(clusterProfiles)" = "['default']" ]
[[ "$(clusterSecret)" =~ ^[0-9a-f]{64}$ ]]
stop
