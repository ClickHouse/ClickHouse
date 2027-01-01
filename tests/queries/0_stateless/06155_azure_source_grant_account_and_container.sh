#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: requires Azure
# Tag no-replicated-database: without enable_read_write_grants, replicated access storage drops grant filters

# A filtered `AZURE` source grant is matched against the URL of the blob, so it allows its blob path only in the account and
# the container that it names.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
user="u_06155_${CLICKHOUSE_DATABASE}"
container="cont-06155-$(echo "${CLICKHOUSE_DATABASE}" | tr _ -)"
url="http://localhost:10000/devstoreaccount1"
key="Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
conn="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=$key;BlobEndpoint=$url;"
sas="sv=2022-11-02&ss=b&srt=sco&sp=rl&se=2099-01-01T00:00:00Z&sig=c2ln"
# OneLake writes go to `DfsEndpoint`, which here is not the DFS host of `BlobEndpoint`.
fabric="BlobEndpoint=https://ws.blob.fabric.microsoft.com/;DfsEndpoint=$url;AccountName=devstoreaccount1;AccountKey=$key;"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
${CLICKHOUSE_CLIENT} --multiquery -q "
CREATE TABLE $db.t (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO $db.t VALUES (1);
CREATE USER $user;
GRANT CREATE TEMPORARY TABLE ON *.* TO $user;
GRANT BACKUP, SELECT ON $db.t TO $user;
GRANT CREATE TABLE, INSERT ON $db.* TO $user;
GRANT TABLE ENGINE ON MergeTree TO $user;
GRANT READ, WRITE ON AZURE('$url/$container/$db/data/.*') TO $user;
GRANT WRITE ON AZURE('$url/$container/$db/pct/%41/.*') TO $user;
GRANT WRITE ON AZURE('$url/$container/$db/pw/[^1]*') TO $user;
GRANT WRITE ON AZURE('$url/$container/$db/ren/a.csv') TO $user;
GRANT READ ON AZURE('$db/old/.*') TO $user;
GRANT READ ON AZURE('$url/[\$]logs/$db/.*') TO $user;
GRANT READ ON AZURE('$url/$container//$db/ls/.*') TO $user;
GRANT WRITE ON AZURE('https://ws\.blob\.fabric\.microsoft\.com/$container/$db/data/.*') TO $user;
GRANT READ ON AZURE('https://devstoreaccount1\.blob\.core\.windows\.net/$container/$db/data/.*') TO $user;
"

# Prints whether the query was refused for the named grant; otherwise "not denied" and the HTTP status of the Azure
# error or the name of the error, if any.
function check()
{
    local grant=$1 query=$2 out
    out=$(${CLICKHOUSE_CLIENT} --user "$user" -q "$query" 2>&1)
    if grep -q -F "necessary to have the grant $grant" <<< "$out"; then
        echo "denied $grant"
    else
        echo "not denied$(grep -o -m1 -E 'StorageException: [0-9]+|\([A-Z_]+\)$' <<< "$out" | head -n1 | sed -E 's/^StorageException: /, HTTP /; s/^\((.*)\)$/, \1/')"
    fi
}

# azure <storage account URL> <account name> <container> <blob path>
function azure()
{
    echo "azureBlobStorage('$1', '$3', '$4', '$2', '$key', 'CSV', 'auto', 'x UInt8')"
}

${CLICKHOUSE_CLIENT} --user "$user" -q "INSERT INTO FUNCTION $(azure "$url" devstoreaccount1 "$container" "$db/data/a.csv") SELECT 1"
echo "granted location: $(${CLICKHOUSE_CLIENT} --user "$user" -q "SELECT x FROM $(azure "$url" devstoreaccount1 "$container" "$db/data/a.csv")")"
echo "granted location, connection string: $(${CLICKHOUSE_CLIENT} --user "$user" -q "SELECT x FROM azureBlobStorage('$conn', '$container', '$db/data/a.csv', 'CSV', 'auto', 'x UInt8')")"
echo "granted location, upper case scheme and host: $(${CLICKHOUSE_CLIENT} --user "$user" -q "SELECT x FROM $(azure "HTTP://LOCALHOST:10000/devstoreaccount1" devstoreaccount1 "$container" "$db/data/a.csv")")"
echo "another container: $(check 'READ ON AZURE' "SELECT x FROM $(azure "$url" devstoreaccount1 "other-$container" "$db/data/a.csv")")"
echo "another container, write: $(check 'WRITE ON AZURE' "INSERT INTO FUNCTION $(azure "$url" devstoreaccount1 "other-$container" "$db/data/a.csv") SELECT 1")"
echo "another account: $(check 'READ ON AZURE' "SELECT x FROM $(azure "http://localhost:10000/otheraccount" otheraccount "$container" "$db/data/a.csv")")"
echo "another account, write: $(check 'WRITE ON AZURE' "INSERT INTO FUNCTION $(azure "http://localhost:10000/otheraccount" otheraccount "$container" "$db/data/a.csv") SELECT 1")"
echo "another path: $(check 'READ ON AZURE' "SELECT x FROM $(azure "$url" devstoreaccount1 "$container" "$db/other/a.csv")")"
echo "a filter of the blob path alone: $(check 'READ ON AZURE' "SELECT x FROM $(azure "$url" devstoreaccount1 "$container" "$db/old/a.csv")")"
echo "a system container: $(check 'READ ON AZURE' "SELECT x FROM $(azure "$url" devstoreaccount1 "\$logs" "$db/a.csv")")"
echo "a leading slash in the blob path: $(check 'READ ON AZURE' "SELECT x FROM $(azure "$url" devstoreaccount1 "$container" "/$db/ls/a.csv")")"
echo "a SAS in the account URL: $(check 'READ ON AZURE' "SELECT x FROM azureBlobStorage('$url?$sas', '$container', '$db/data/a.csv', 'CSV', 'auto', 'x UInt8')")"
echo "a SAS in the connection string: $(check 'READ ON AZURE' "SELECT x FROM azureBlobStorage('BlobEndpoint=$url;SharedAccessSignature=$sas;', '$container', '$db/data/a.csv', 'CSV', 'auto', 'x UInt8')")"
echo "a port not followed by / in the connection string: $(check 'READ ON AZURE' "SELECT x FROM azureBlobStorage('BlobEndpoint=http://localhost:10000;AccountName=devstoreaccount1;AccountKey=$key;', '$container', '$db/data/a.csv', 'CSV', 'auto', 'x UInt8')")"
echo "DESCRIBE in another container: $(check 'READ ON AZURE' "DESCRIBE TABLE azureBlobStorage('$url', 'other-$container', '$db/data/a.csv', 'devstoreaccount1', '$key', 'CSV')")"
echo "the cluster function, granted location: $(${CLICKHOUSE_CLIENT} --user "$user" -q "SELECT x FROM azureBlobStorageCluster('test_shard_localhost', '$url', '$container', '$db/data/a.csv', 'devstoreaccount1', '$key', 'CSV', 'auto', 'x UInt8')")"
echo "the cluster function, a filter of the blob path alone: $(check 'READ ON AZURE' "SELECT x FROM azureBlobStorageCluster('test_shard_localhost', '$url', '$container', '$db/old/a.csv', 'devstoreaccount1', '$key', 'CSV', 'auto', 'x UInt8')")"
# Passes the grant, then is refused for the server's own identity before any request.
echo "url('abfss://...'), granted location: $(check 'READ ON AZURE' "SELECT x FROM url('abfss://$container@devstoreaccount1.dfs.core.windows.net/$db/data/a.csv', 'CSV', 'x UInt8') SETTINGS s3_allow_server_credentials_in_user_queries = 0")"
echo "url('abfss://...'), a filter of the blob path alone: $(check 'READ ON AZURE' "SELECT x FROM url('abfss://$container@devstoreaccount1.dfs.core.windows.net/$db/old/a.csv', 'CSV', 'x UInt8')")"
echo "a OneLake DFS endpoint elsewhere, write: $(check 'WRITE ON AZURE' "INSERT INTO FUNCTION azureBlobStorage('$fabric', '$container', '$db/data/a.csv', 'CSV', 'auto', 'x UInt8') SETTINGS azure_truncate_on_insert = 1 SELECT 1")"

${CLICKHOUSE_CLIENT} --user "$user" -q "INSERT INTO FUNCTION $(azure "$url" devstoreaccount1 "$container" "$db/pct/%41/{_partition_id}.csv") PARTITION BY x SELECT number FROM numbers(2)"
echo "partitions with an escape in the path: $(${CLICKHOUSE_CLIENT} -q "SELECT arraySort(groupArray(x)) FROM (SELECT x FROM $(azure "$url" devstoreaccount1 "$container" "$db/pct/%41/0.csv") UNION ALL SELECT x FROM $(azure "$url" devstoreaccount1 "$container" "$db/pct/%41/1.csv"))")"
echo "a partition outside the grant: $(check 'WRITE ON AZURE' "INSERT INTO FUNCTION $(azure "$url" devstoreaccount1 "$container" "$db/pw/{_partition_id}.csv") PARTITION BY x SELECT number FROM numbers(2)")"

${CLICKHOUSE_CLIENT} --user "$user" -q "INSERT INTO FUNCTION $(azure "$url" devstoreaccount1 "$container" "$db/ren/a.csv") SELECT 1"
echo "a renamed key outside the grant: $(check 'WRITE ON AZURE' "INSERT INTO FUNCTION $(azure "$url" devstoreaccount1 "$container" "$db/ren/a.csv") SETTINGS azure_truncate_on_insert = 0, azure_create_new_file_on_insert = 1 SELECT 1")"

echo "backup: $(${CLICKHOUSE_CLIENT} --user "$user" -q "BACKUP TABLE $db.t TO AzureBlobStorage('$url', '$container', '$db/data/backup', 'devstoreaccount1', '$key')" | cut -f2)"
echo "backup to another container: $(check 'WRITE ON AZURE' "BACKUP TABLE $db.t TO AzureBlobStorage('$url', 'other-$container', '$db/data/backup', 'devstoreaccount1', '$key')")"
echo "restore: $(${CLICKHOUSE_CLIENT} --user "$user" -q "RESTORE TABLE $db.t AS $db.r FROM AzureBlobStorage('$url', '$container', '$db/data/backup', 'devstoreaccount1', '$key')" | cut -f2)"
echo "restored rows: $(${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db.r")"
echo "restore from another container: $(check 'READ ON AZURE' "RESTORE TABLE $db.t AS $db.r2 FROM AzureBlobStorage('$url', 'other-$container', '$db/data/backup', 'devstoreaccount1', '$key')")"

# Each of these would match the filter on `$url/$container/$db/data/` if the container URL were not refused.
echo "escaped dot segments in the account URL: $(check 'READ ON AZURE' "SELECT x FROM $(azure "$url/$container/$db/data/%2e%2e/%2e%2e/%2e%2e/%2e%2e/otheraccount" otheraccount c a.csv)")"
echo "dot segments in the container: $(check 'READ ON AZURE' "SELECT x FROM $(azure "$url" devstoreaccount1 "$container/$db/data/../../../../otheraccount/c" a.csv)")"
echo "empty segment in the container: $(check 'READ ON AZURE' "SELECT x FROM $(azure "$url" devstoreaccount1 "$container/$db/data/" a.csv)")"
echo "query in the account URL: $(check 'READ ON AZURE' "SELECT x FROM $(azure "$url?x=/$container/$db/data" devstoreaccount1 "$container" "$db/data/a.csv")")"
echo "query in the container: $(check 'WRITE ON AZURE' "BACKUP TABLE $db.t TO AzureBlobStorage('$url', '$container/$db/data/x?y', 'a', 'devstoreaccount1', '$key')")"
echo "fragment in the container: $(check 'READ ON AZURE' "SELECT x FROM $(azure "$url" devstoreaccount1 "$container/$db/data/x#y" a.csv)")"
# `\\` in a string literal is one `\`.
bs="\\\\"
echo "backslash in the container: $(check 'READ ON AZURE' "SELECT x FROM $(azure "$url" devstoreaccount1 "$container/$db/data/..$bs..$bs..$bs..${bs}otheraccount${bs}c" a.csv)")"
echo "backslash in the blob path: $(check 'READ ON AZURE' "SELECT x FROM $(azure "$url" devstoreaccount1 "$container" "$db/data/x$bs..$bs..${bs}a.csv")")"
