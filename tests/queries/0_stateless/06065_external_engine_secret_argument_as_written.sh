#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the MySQL, PostgreSQL and MongoDB table engines

# A new MySQL, PostgreSQL or MongoDB table stores the value of an expression argument in its metadata file, except
# the value of a secret argument: the password, a TLS key or certificate, a MongoDB URI or options stay as written.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

DATA="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}_data"
rm -rf "${DATA:?}"

$CLICKHOUSE_LOCAL --path="${DATA}" -m -q "
SET use_hive_partitioning = 1;
CREATE TABLE t_mysql (x UInt8) ENGINE = MySQL('127.0.0.1:3306', 'd', if(getSetting('use_hive_partitioning'), 'a', 'b'), 'u', concat('SEC', 'RET1'),
    ssl_cert_pem = concat('SEC', 'RET2'), ssl_key_pem = concat('SEC', 'RET3'), ssl_key_passphrase = concat('SEC', 'RET4'));
CREATE TABLE t_postgresql (x UInt8) ENGINE = PostgreSQL('127.0.0.1:5432', 'd', if(getSetting('use_hive_partitioning'), 'a', 'b'), 'u', concat('SEC', 'RET5'),
    sslmode = if(getSetting('use_hive_partitioning'), 'require', 'disable'), sslrootcert_pem = concat('SEC', 'RET6'));
CREATE TABLE t_mongodb (x UInt8) ENGINE = MongoDB('127.0.0.1:27017', 'd', if(getSetting('use_hive_partitioning'), 'a', 'b'), 'u', concat('SEC', 'RET7'),
    concat('tlsCertificateKeyFilePassword=', 'SECRET8'));
CREATE TABLE t_mongodb_uri (x UInt8) ENGINE = MongoDB(concat('mongodb://u:', 'SECRET9', '@127.0.0.1:27017/d'), if(getSetting('use_hive_partitioning'), 'a', 'b'));
-- A URI without a password is stored.
CREATE TABLE t_mongodb_uri_no_password (x UInt8) ENGINE = MongoDB(concat('mongodb://127.0.0.1:27017/', if(getSetting('use_hive_partitioning'), 'a', 'b')), 'c');
"

for table in t_mysql t_postgresql t_mongodb t_mongodb_uri t_mongodb_uri_no_password
do
    $CLICKHOUSE_LOCAL -q "SELECT raw_blob FROM file('${DATA}/metadata/default/${table}.sql', 'RawBLOB') FORMAT RawBLOB" | grep '^ENGINE'
done

rm -rf "${DATA:?}"
