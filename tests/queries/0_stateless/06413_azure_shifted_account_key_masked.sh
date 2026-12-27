#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test build has no Azure, whose arguments it then hides whole

# An extra or misplaced argument shifts the account key out of its slot. The statement is rejected, but it is logged
# first, so every argument that can be a key is hidden wherever it is. A valid statement hides only the key.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

url="'https://account.blob.core.windows.net', 'container', 'blob'"

while read -r arguments; do
    echo "-- $arguments"
    $CLICKHOUSE_FORMAT --oneline --multiquery <<QUERIES | grep -o "'blob'.*"
SELECT * FROM azureBlobStorage($url, $arguments);
SELECT * FROM azureBlobStorageCluster('cluster', $url, $arguments);
CREATE TABLE t (x UInt8) ENGINE = AzureBlobStorage($url, $arguments);
CREATE TABLE t (x UInt8) ENGINE = AzureQueue($url, $arguments);
QUERIES
done <<'ARGUMENTS'
NOSIGN, 'account', 'plain_key', 'CSV', 'auto', 'x UInt8'
'extra', 'account', 'plain_key'
'CSV', 'account', 'plain_key'
'CSV', 'none', 'account', 'plain_key'
'CSV', 'none', 'hive', 'plain_key', 'x UInt8'
'plain_key'
'plain_key', 'CSV', 'auto'
'account', ['plain_key']
'account', 'plain_key\n'
'account', 'plain\nkey plain_key', 'CSV'
NOSIGN, 'account', ' plain_key '
'account', 'plain_key'
'account', 'plain_key', 'x UInt8'
'account', 'plain_key', 'CSV', 'gzip', 'hive', true, 'x UInt8'
'x UInt8'
'CSV', 'auto', 'x UInt8'
'CSV', 'ZSTD', 'wildcard', false, 'auto'
ARGUMENTS

echo "-- other positions"
$CLICKHOUSE_FORMAT --oneline --multiquery <<'QUERIES' | grep .
SELECT * FROM azureBlobStorage('https://account.blob.core.windows.net/container/blob', 'sp=r&sig=plain_key', 'CSV');
SELECT * FROM azureBlobStorage('https://account.blob.core.windows.net/container/blob', concat('sp=r&sig=', 'plain_key'), 'CSV');
BACKUP TABLE t TO AzureBlobStorage('https://account.blob.core.windows.net', concat('cont', 'ainer'), concat('bl', 'ob'), 'account', 'plain_key');
BACKUP TABLE t TO AzureBlobStorage('https://account.blob.core.windows.net', container = 'container', blob_path = 'blob', 'account', 'plain_key');
BACKUP TABLE t TO AzureBlobStorage('https://account.blob.core.windows.net', 'container', 'blob', 'account', 'plain_key\n');
QUERIES
