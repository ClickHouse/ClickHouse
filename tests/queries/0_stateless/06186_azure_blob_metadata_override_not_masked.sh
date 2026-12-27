#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the fast test build has no Azure, whose arguments it then hides whole

# A `metadata.<name>` override of an Azure named collection sets blob metadata, not a credential, so
# the secret masker shows it as written. Any other unknown key can carry a credential and stays hidden.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

while read -r query; do
    $CLICKHOUSE_FORMAT --oneline --query "$query"
done <<'EOF'
SELECT * FROM azureBlobStorage(azure_conf, `metadata.env` = 'prod', blob_path = 'blob')
CREATE TABLE test_azure (key UInt64) ENGINE = AzureBlobStorage(azure_conf, `metadata.env` = 'prod')
SELECT * FROM azureBlobStorage(azure_conf, `metadata.a.b` = 'plain_secret', blob_path = 'blob')
CREATE TABLE test_azure (key UInt64) ENGINE = AzureBlobStorage(azure_conf, `metadata.a.b` = 'plain_secret')
EOF
