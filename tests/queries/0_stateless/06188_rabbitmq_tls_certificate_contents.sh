#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: the RabbitMQ engine is not built in the fast test.
# Tag no-replicated-database: named collections are server-global, not database-scoped.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The certificates and keys of RabbitMQ given as contents are accepted from SQL and hidden like passwords.
# `rabbitmq_queue_consume = 1` creates a table without connecting, after the contents are loaded.

# A self-signed certificate with its key, and a key of another pair.
CERT="-----BEGIN CERTIFICATE-----
MIIBizCCATGgAwIBAgIUBZTY16wiRQQqvNOkPF6xXMwlJ1UwCgYIKoZIzj0EAwIw
GjEYMBYGA1UEAwwPY2xpY2tob3VzZS10ZXN0MCAXDTI2MTIxNDIyMTAxN1oYDzIx
MjYxMTIwMjIxMDE3WjAaMRgwFgYDVQQDDA9jbGlja2hvdXNlLXRlc3QwWTATBgcq
hkjOPQIBBggqhkjOPQMBBwNCAAQBOEXi5w4BJWPxOTHr2OgsAtSpzJ4YwduQu9LU
VZ7NJ6G1Li2S1fakhIj0nOC9ktCvohCgcTA/zSjFvvUD7n7jo1MwUTAdBgNVHQ4E
FgQUZpPW+GTmhcE1jybZh9xiKDsCHSQwHwYDVR0jBBgwFoAUZpPW+GTmhcE1jybZ
h9xiKDsCHSQwDwYDVR0TAQH/BAUwAwEB/zAKBggqhkjOPQQDAgNIADBFAiA0j0fQ
pTwOeIRsFLo86tnct+lyX6zcj+xIrS7ygwqRCgIhALsdZSkYXz2qB7XVVtVwdDl+
VwgrDyoBruqx9682eoXl
-----END CERTIFICATE-----
"
KEY="-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgTHRvdkxOOhEC8ndP
aGeGi+jj1VW1hx41BSOtdiUi1DyhRANCAAQBOEXi5w4BJWPxOTHr2OgsAtSpzJ4Y
wduQu9LUVZ7NJ6G1Li2S1fakhIj0nOC9ktCvohCgcTA/zSjFvvUD7n7j
-----END PRIVATE KEY-----
"
OTHER_KEY="-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgtaTXZNKq2/ucm2PW
Rz/l23eE76n0CM8b47Oj5J5SxxihRANCAARRxfrhVGob9ZJ4xkrTuRip+wTILylt
Hep1A+rN2a8i+q71vXE4wcO4AnAQH6ybHryNMII9xWmhhjU1Fou/oT2I
-----END PRIVATE KEY-----
"

SQL_COLLECTION="rmq_pem_${CLICKHOUSE_DATABASE}"
EMPTY_COLLECTION="rmq_no_pem_${CLICKHOUSE_DATABASE}"
DESTINATION="rabbitmq_host_port = '127.0.0.1:1', rabbitmq_username = 'u', rabbitmq_password = 'p', rabbitmq_exchange_name = 'e', rabbitmq_format = 'JSONEachRow'"
TLS="rabbitmq_secure = 1, rabbitmq_queue_consume = 1"

# Prints OK, or the name of the error of the statement $2 and the text $1 if its message has it.
run()
{
    local output
    output=$(${CLICKHOUSE_CLIENT} --send_logs_level=fatal -q "$2" 2>&1)
    if [ -z "${output}" ]; then
        echo "OK"
    else
        echo "$(grep -o -m1 -E '\([A-Z_]{3,}\)' <<< "${output}" | tr -d '()') $(grep -o -m1 -F -- "$1" <<< "${output}")"
    fi
}

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
        DROP TABLE IF EXISTS t1;
        DROP TABLE IF EXISTS t2;
        DROP TABLE IF EXISTS t3;
        DROP NAMED COLLECTION IF EXISTS ${SQL_COLLECTION};
        DROP NAMED COLLECTION IF EXISTS ${EMPTY_COLLECTION};"
}
cleanup
trap cleanup EXIT

echo "1 contents in SETTINGS"
run '' "CREATE TABLE t1 (key UInt64) ENGINE = RabbitMQ SETTINGS ${DESTINATION}, ${TLS}, rabbitmq_ca_pem = '${CERT}', rabbitmq_client_cert_pem = '${CERT}', rabbitmq_client_key_pem = '${KEY}'"
echo "2 contents are hidden"
${CLICKHOUSE_CLIENT} -q "SELECT countSubstrings(create_table_query, '[HIDDEN]'), position(create_table_query, 'BEGIN') FROM system.tables WHERE database = currentDatabase() AND name = 't1'"
${CLICKHOUSE_CLIENT} -q "SHOW CREATE TABLE t1" | grep -c 'BEGIN'
${CLICKHOUSE_FORMAT} --oneline <<< "CREATE TABLE t (key UInt64) ENGINE = RabbitMQ(collection, rabbitmq_client_key_pem = 'x') SETTINGS rabbitmq_ca_pem = 'y'"

echo "3 contents in a collection created by SQL"
${CLICKHOUSE_CLIENT} -q "CREATE NAMED COLLECTION ${SQL_COLLECTION} AS ${DESTINATION}, rabbitmq_secure = '1', rabbitmq_queue_consume = '1', rabbitmq_ca_pem = '${CERT}', rabbitmq_client_cert_pem = '${CERT}', rabbitmq_client_key_pem = '${KEY}'"
run '' "CREATE TABLE t2 (key UInt64) ENGINE = RabbitMQ(${SQL_COLLECTION})"
echo "4 empty contents as an override of the collection"
for name in rabbitmq_ca_pem rabbitmq_client_cert_pem rabbitmq_client_key_pem; do
    run "\`${name}\` of the named collection cannot be dropped" "CREATE TABLE t3 (key UInt64) ENGINE = RabbitMQ(${SQL_COLLECTION}, ${name} = '')"
done
echo "5 empty contents in SETTINGS over the collection"
for name in rabbitmq_ca_pem rabbitmq_client_cert_pem rabbitmq_client_key_pem; do
    run "\`${name}\` of the named collection cannot be dropped" "CREATE TABLE t3 (key UInt64) ENGINE = RabbitMQ(${SQL_COLLECTION}) SETTINGS ${name} = ''"
done
echo "6 empty contents over a collection without contents"
${CLICKHOUSE_CLIENT} -q "CREATE NAMED COLLECTION ${EMPTY_COLLECTION} AS ${DESTINATION}, rabbitmq_secure = '1', rabbitmq_queue_consume = '1'"
run '' "CREATE TABLE t3 (key UInt64) ENGINE = RabbitMQ(${EMPTY_COLLECTION}, rabbitmq_ca_pem = '')"

echo "7 contents together with the path of the collection"
run '`rabbitmq_ca_file` and `rabbitmq_ca_pem`' "CREATE TABLE t4 (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_certificates, rabbitmq_queue_consume = 1, rabbitmq_ca_pem = '${CERT}')"
run '`rabbitmq_client_cert_file` and `rabbitmq_client_cert_pem`' "CREATE TABLE t4 (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_certificates, rabbitmq_queue_consume = 1, rabbitmq_client_cert_pem = '${CERT}')"
run '`rabbitmq_client_key_file` and `rabbitmq_client_key_pem`' "CREATE TABLE t4 (key UInt64) ENGINE = RabbitMQ(rabbitmq_config_certificates, rabbitmq_queue_consume = 1, rabbitmq_client_key_pem = '${KEY}')"
echo "8 client certificate without its key"
run 'must be specified together' "CREATE TABLE t5 (key UInt64) ENGINE = RabbitMQ SETTINGS ${DESTINATION}, ${TLS}, rabbitmq_client_cert_pem = '${CERT}'"
echo "9 key of another certificate"
run 'Cannot use the private key of' "CREATE TABLE t6 (key UInt64) ENGINE = RabbitMQ SETTINGS ${DESTINATION}, ${TLS}, rabbitmq_client_cert_pem = '${CERT}', rabbitmq_client_key_pem = '${OTHER_KEY}'"
echo "10 contents that are not a certificate"
run 'Cannot read the certificates of' "CREATE TABLE t7 (key UInt64) ENGINE = RabbitMQ SETTINGS ${DESTINATION}, ${TLS}, rabbitmq_ca_pem = 'not a certificate'"
echo "11 contents that are not a key"
run 'Cannot read the private key of' "CREATE TABLE t8 (key UInt64) ENGINE = RabbitMQ SETTINGS ${DESTINATION}, ${TLS}, rabbitmq_client_cert_pem = '${CERT}', rabbitmq_client_key_pem = 'not a key'"
echo "12 contents without TLS"
run 'without a TLS connection' "CREATE TABLE t9 (key UInt64) ENGINE = RabbitMQ SETTINGS ${DESTINATION}, rabbitmq_queue_consume = 1, rabbitmq_ca_pem = '${CERT}'"
