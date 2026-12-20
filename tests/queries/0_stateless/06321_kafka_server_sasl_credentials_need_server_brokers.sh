#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest -- requires Kafka

# The SASL secrets of the `<kafka>` section of the server configuration are used only when that configuration also sets
# the brokers. The refusal happens when the client is built, before any network I/O.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${work_dir}"
mkdir -p "${work_dir}"

credentials="<sasl_username>u</sasl_username><sasl_password>p</sasl_password>"
pinned="<bootstrap_servers>127.0.0.1:1</bootstrap_servers>"
oidc="<security_protocol>sasl_plaintext</security_protocol><sasl_mechanism>OAUTHBEARER</sasl_mechanism>
    <sasl_oauthbearer_method>oidc</sasl_oauthbearer_method><sasl_oauthbearer_client_id>c</sasl_oauthbearer_client_id>
    <sasl_oauthbearer_client_secret>s</sasl_oauthbearer_client_secret>
    <sasl_oauthbearer_token_endpoint_url>http://127.0.0.1:1/token</sasl_oauthbearer_token_endpoint_url>"
table_sasl=", kafka_security_protocol = 'sasl_plaintext', kafka_sasl_mechanism = 'PLAIN'"
insert="INSERT INTO t VALUES ('a');"

# $1: the properties of the `<kafka>` section, $2: more settings of the table, $3: the query.
function run_case()
{
    cat > "${work_dir}/config.xml" <<EOF
<clickhouse>
    <kafka>
        <message_timeout_ms>1000</message_timeout_ms>
        <socket_connection_setup_timeout_ms>1000</socket_connection_setup_timeout_ms>
        $1
    </kafka>
</clickhouse>
EOF
    ${CLICKHOUSE_LOCAL} --config-file "${work_dir}/config.xml" -m -q "
CREATE TABLE t (s String) ENGINE = Kafka SETTINGS kafka_broker_list = '127.0.0.1:1', kafka_topic_list = 'x',
    kafka_group_name = 'g', kafka_format = 'LineAsString'$2;
$3" 2>&1 | grep -cF 'are used only for the brokers that the server configuration sets' || :
}

echo "PLAIN, producer"
run_case "${credentials}" "${table_sasl}" "${insert}"
echo "PLAIN, consumer"
run_case "${credentials}" "${table_sasl}" "SELECT * FROM t SETTINGS stream_like_engine_allow_direct_select = 1, max_execution_time = 5;"
echo "SCRAM from the configuration"
run_case "<security_protocol>sasl_plaintext</security_protocol><sasl_mechanism>SCRAM-SHA-256</sasl_mechanism>${credentials}" "" "${insert}"
echo "only the password in the table"
run_case "${credentials}" "${table_sasl}, kafka_sasl_password = 'q'" "${insert}"
echo "the username and the password in the table"
run_case "${credentials}" "${table_sasl}, kafka_sasl_username = 'v', kafka_sasl_password = 'q'" "${insert}"
echo "brokers in the configuration"
run_case "${credentials}${pinned}" "${table_sasl}" "${insert}"
echo "OAUTHBEARER"
run_case "${oidc}" "" "${insert}"
echo "OAUTHBEARER, brokers in the configuration"
run_case "${oidc}${pinned}" "" "${insert}"

rm -rf "${work_dir}"
