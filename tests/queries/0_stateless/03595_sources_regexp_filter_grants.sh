#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user1="user03595_1_${CLICKHOUSE_DATABASE}_$RANDOM"
user2="user03595_2_${CLICKHOUSE_DATABASE}_$RANDOM"

${CLICKHOUSE_CLIENT} <<EOF
-- Cleanup
DROP USER IF EXISTS $user1, $user2;
CREATE USER $user1;
CREATE USER $user2;
GRANT CREATE TEMPORARY TABLE ON *.* TO $user1;
EOF

${CLICKHOUSE_CLIENT} --query "GRANT READ ON URL('http://localhost:812[1-3]/.*') TO $user1 WITH GRANT OPTION";
(( $(${CLICKHOUSE_CLIENT} --user $user1 --query "SELECT * FROM url('http://localhost:8124/', LineAsString) FORMAT Null;" 2>&1 | grep -c "Not enough privileges") >= 1 )) && echo "OK" || echo "UNEXPECTED"
${CLICKHOUSE_CLIENT} --user $user1 --query "SELECT * FROM url('http://localhost:8123/', LineAsString) FORMAT Null;";

echo '--without grants--'
${CLICKHOUSE_CLIENT} --query "REVOKE READ ON URL FROM $user1";
(( $(${CLICKHOUSE_CLIENT} --user $user1 --query "SELECT * FROM url('http://localhost:8124/', LineAsString) FORMAT Null;" 2>&1 | grep -c "Not enough privileges") >= 1 )) && echo "OK" || echo "UNEXPECTED"
(( $(${CLICKHOUSE_CLIENT} --user $user1 --query "SELECT * FROM url('http://localhost:8123/', LineAsString) FORMAT Null;" 2>&1 | grep -c "Not enough privileges") >= 1 )) && echo "OK" || echo "UNEXPECTED"

echo '--multiple grants--'
${CLICKHOUSE_CLIENT} --query "GRANT READ ON URL('http://localhost:912.*') TO $user1";
${CLICKHOUSE_CLIENT} --query "GRANT READ ON URL('http://localhost:812.*') TO $user1";
${CLICKHOUSE_CLIENT} --query "GRANT READ ON S3('http://localhost:11111/.*') TO $user1";
${CLICKHOUSE_CLIENT} --user $user1 --query "SELECT * FROM url('http://localhost:8123/', LineAsString) FORMAT Null;";
${CLICKHOUSE_CLIENT} --user $user1 --query "SELECT * FROM s3('http://localhost:11111/test/a.tsv', 'TSV') FORMAT Null;";
echo 'OK'

echo '--wrong grant--'
${CLICKHOUSE_CLIENT} --query "REVOKE READ ON URL FROM $user1";
${CLICKHOUSE_CLIENT} --query "GRANT WRITE ON URL('http://localhost:812.*') TO $user1";
(( $(${CLICKHOUSE_CLIENT} --user $user1 --query "SELECT * FROM url('http://localhost:8123/', LineAsString) FORMAT Null;" 2>&1 | grep -c "Not enough privileges") >= 1 )) && echo "OK" || echo "UNEXPECTED"

echo '--partial revokes--'
${CLICKHOUSE_CLIENT} --query "REVOKE ALL ON *.* FROM $user1";
${CLICKHOUSE_CLIENT} --query "GRANT READ ON URL('http://localhost:812.*') TO $user1";
${CLICKHOUSE_CLIENT} --query "GRANT CREATE TEMPORARY TABLE ON *.* TO $user1;";
${CLICKHOUSE_CLIENT} --user $user1 --query "SELECT * FROM url('http://localhost:8123/', LineAsString) FORMAT Null;";
${CLICKHOUSE_CLIENT} --query "REVOKE READ ON URL('foo.*') FROM $user1; -- { serverError BAD_ARGUMENTS }";
${CLICKHOUSE_CLIENT} --user $user1 --query "SELECT * FROM url('http://localhost:8123/', LineAsString) FORMAT Null;";
${CLICKHOUSE_CLIENT} --query "REVOKE READ ON URL('http://localhost:812.*') FROM $user1";
(( $(${CLICKHOUSE_CLIENT} --user $user1 --query "SELECT * FROM url('http://localhost:8123/', LineAsString) FORMAT Null;" 2>&1 | grep -c "Not enough privileges") >= 1 )) && echo "OK" || echo "UNEXPECTED"

echo '--invalid regexp--'
# The pattern is no longer compiled by the parser: an invalid one is rejected by the
# interpreter with CANNOT_COMPILE_REGEXP instead of a syntax error.
(( $(${CLICKHOUSE_CLIENT} --user $user1 --query "GRANT READ ON URL('(\w+) \1') TO $user1;" 2>&1 | grep -c "CANNOT_COMPILE_REGEXP") >= 1 )) && echo "OK" || echo "UNEXPECTED"
(( $(${CLICKHOUSE_CLIENT} --user $user1 --query "GRANT READ ON URL('(?Pempty_name)') TO $user1;" 2>&1 | grep -c "CANNOT_COMPILE_REGEXP") >= 1 )) && echo "OK" || echo "UNEXPECTED"


${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $user1, $user2;
EOF

# arrowFlight is matched against `host:port` as written, 8815 when the port is omitted; a host with other characters
# is rejected before the grants are checked. The ports are closed: a query the grant allows fails to connect instead of
# with ACCESS_DENIED.
reader="user03595_reader_${CLICKHOUSE_DATABASE}_$RANDOM"
default_port="user03595_default_port_${CLICKHOUSE_DATABASE}_$RANDOM"
writer="user03595_writer_${CLICKHOUSE_DATABASE}_$RANDOM"
wide="user03595_wide_${CLICKHOUSE_DATABASE}_$RANDOM"
v6="user03595_v6_${CLICKHOUSE_DATABASE}_$RANDOM"
nc="nc03595_${CLICKHOUSE_DATABASE}"

function is_denied()
{
    local out
    out=$(${CLICKHOUSE_CLIENT} --user "$1" --query "$2" 2>&1)
    if grep -q "ACCESS_DENIED" <<< "$out"; then echo "denied"
    elif grep -q "ARROWFLIGHT_FETCH_SCHEMA_ERROR" <<< "$out"; then echo "not denied"
    elif grep -q "BAD_ARGUMENTS" <<< "$out"; then echo "rejected"
    else echo "unexpected: $out"; fi
}

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $reader, $default_port, $writer, $wide, $v6;
DROP NAMED COLLECTION IF EXISTS $nc;
CREATE USER $reader;
CREATE USER $default_port;
CREATE USER $writer;
CREATE USER $wide;
CREATE USER $v6;
GRANT CREATE TEMPORARY TABLE ON *.* TO $reader, $default_port, $writer, $wide, $v6;
GRANT READ ON ARROW_FLIGHT('localhost(:56789)?') TO $reader;
GRANT READ ON ARROW_FLIGHT('localhost:8815') TO $default_port;
GRANT WRITE ON ARROW_FLIGHT('localhost(:56789)?') TO $writer;
GRANT READ ON ARROW_FLIGHT TO $writer;
GRANT READ ON ARROW_FLIGHT('.*:56789') TO $wide;
GRANT READ ON ARROW_FLIGHT('[[]::1[]]:56789') TO $v6;
CREATE NAMED COLLECTION $nc AS host = 'localhost', port = 56790, dataset = 'ds', use_basic_authentication = false;
GRANT NAMED COLLECTION ON $nc TO $reader;
EOF

echo '--arrowFlight endpoint--'
is_denied "$reader" "SELECT * FROM arrowFlight('localhost:56789', 'ds')"
is_denied "$reader" "SELECT * FROM arrowFlight('localhost:56790', 'ds')"
is_denied "$reader" "SELECT * FROM arrowFlight('127.0.0.1:56789', 'ds')"
is_denied "$reader" "SELECT * FROM arrowFlight($nc)"
is_denied "$default_port" "SELECT * FROM arrowFlight('localhost', 'ds')"
is_denied "$writer" "INSERT INTO FUNCTION arrowFlight('localhost:56789', 'ds') SELECT 1"
is_denied "$writer" "INSERT INTO FUNCTION arrowFlight('localhost:56790', 'ds') SELECT 1"
is_denied "$wide" "SELECT * FROM arrowFlight('localhost:56789', 'ds')"
is_denied "$wide" "SELECT * FROM arrowFlight('localhost?x:56789', 'ds')"
is_denied "$wide" "DESCRIBE TABLE arrowFlight('localhost%00.x:56789', 'ds')"
is_denied "$v6" "SELECT * FROM arrowFlight('[::1]:56789', 'ds')"
is_denied "$v6" "SELECT * FROM arrowFlight('[::1]:56790', 'ds')"
# A host named after a gRPC resolver is resolved as a host name: `unix:56789` is not the Unix socket `56789`.
${CLICKHOUSE_CLIENT} --user "$wide" --query "SELECT * FROM arrowFlight('unix:56789', 'ds')" 2>&1 | grep -q "errors resolving unix:56789" && echo "resolved" || echo "not resolved"

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $reader, $default_port, $writer, $wide, $v6;
DROP NAMED COLLECTION IF EXISTS $nc;
EOF
