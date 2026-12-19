#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the NATS engine is not available in a build without libraries.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The server does not support the full-definition `ATTACH` below, so the block runs in clickhouse-local.
$CLICKHOUSE_LOCAL --queries-file /dev/stdin <<'EOF'
CREATE DATABASE d ENGINE = Atomic;
USE d;

-- SQL named collections stay mutable after a table is created. Create a table while its collection
-- carries no certificates, then replay its stored metadata with a short `ATTACH` after adding a
-- path. The current contents must be validated on every reload; otherwise changing the collection
-- afterwards would bypass the restriction.
CREATE NAMED COLLECTION 05029_nats_existing_sql_collection AS
    nats_url = '127.0.0.1:1', nats_subjects = 'subject', nats_format = 'JSONEachRow',
    nats_startup_connect_tries = 0, nats_reconnect_wait = 1;
-- A full-definition `ATTACH` tolerates a failing connection attempt, so the table exists afterwards
-- and its metadata can be replayed. All of its settings come from the named collection, so the stored
-- definition must carry no `SETTINGS` clause at all.
ATTACH TABLE nats_certificates_from_existing_sql_collection UUID 'c6d2423a-9ab2-4a37-8e56-10e479542002' (key UInt64)
ENGINE = NATS(05029_nats_existing_sql_collection);
DETACH TABLE nats_certificates_from_existing_sql_collection;
ALTER NAMED COLLECTION 05029_nats_existing_sql_collection
    SET nats_secure = 1, nats_ca_file = '/etc/clickhouse-server/server.crt';
ATTACH TABLE nats_certificates_from_existing_sql_collection; -- { serverError BAD_ARGUMENTS }
ALTER NAMED COLLECTION 05029_nats_existing_sql_collection DELETE nats_ca_file;
ATTACH TABLE nats_certificates_from_existing_sql_collection;
DROP TABLE nats_certificates_from_existing_sql_collection;
DROP NAMED COLLECTION 05029_nats_existing_sql_collection;
EOF
