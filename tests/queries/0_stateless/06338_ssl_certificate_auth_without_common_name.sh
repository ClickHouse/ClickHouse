#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the secure HTTP port (`https_port`), which the fast test build leaves out,
#   and starts a further server process, which the fast test image does not carry.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A client certificate names the connecting user either by its `Common Name` or by its
# `subjectAltName` extension: "`Common Name` or `subjectAltName extension` field of the certificate
# is used to identify the connected user", docs/concepts/features/security/external-authenticators/
# ssl-x509.mdx, which lists `<common_name>` and `<subject_alt_name>` under `<ssl_certificates>` of a
# user as alternatives. So a certificate that carries no `Common Name` at all still authenticates
# the user that its SAN names, and it does not authenticate a user that only a `Common Name` names.
#
# The server of the stateless suite never asks for a client certificate:
# `openSSL.server.verificationMode` is `none` in programs/server/config.xml and tests/config/ leaves
# it there, so no `CertificateRequest` is sent and no SQL statement can present a certificate. This
# test therefore starts a server of its own with `clickhouse server --config-file=`, the way
# 06076_proxy1_header_decisions.sh does, with `verificationMode` `relaxed` and a `caConfig` that
# trusts the authority created below. `<https_port>0</https_port>` is the only port, so the OS
# assigns it, concurrent copies cannot collide on one, and the server reports it on its own log
# stream, which is read through a pipe rather than polled.

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.d"
rm -rf "$work" && mkdir -p "$work"
pid=""
cleanup() { [ -n "$pid" ] && kill "$pid" 2>/dev/null; wait 2>/dev/null; rm -rf "$work"; }
trap cleanup EXIT

# A key and a certificate request. $1: the name of the files, $2: the subject. Elliptic-curve keys
# keep the whole generation below a tenth of a second. The certificates are valid for a hundred
# years: the server reads the clock of the bundled musl, which the clock offset job shifts to a time
# between 2038 and 2080 (`choose_clock_offset`, ci/jobs/functional_tests.py), and it alerts
# `certificate expired` for an earlier `notAfter`.
function request()
{
    openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj "$2" \
        -keyout "$work/$1.key" -out "$work/$1.csr" 2>/dev/null
}

# The certificate of a request, signed by the authority. $1: the name of the files, $2: extensions.
function sign()
{
    printf '%s\n' "$2" > "$work/$1.ext"
    openssl x509 -req -in "$work/$1.csr" -CA "$work/ca.crt" -CAkey "$work/ca.key" -set_serial 1 \
        -days 36500 -extfile "$work/$1.ext" -out "$work/$1.crt" 2>/dev/null
}

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 36500 \
    -subj "/CN=covgap_authority" -keyout "$work/ca.key" -out "$work/ca.crt" 2>/dev/null
request server "/CN=localhost"
request with_cn "/CN=covgap_cn"
request no_cn "/O=covgap_organization"   # the subject names an organization and no `Common Name`
sign server "subjectAltName=IP:127.0.0.1"
sign with_cn ""
sign no_cn "subjectAltName=DNS:covgap.san"

# One user is named by a `Common Name` only, the other by a `Subject Alt Name` only, so which of the
# two answers tells which part of the certificate identified the connection.
cat > "$work/config.xml" <<EOF
<clickhouse>
    <logger><level>information</level><console>1</console></logger>
    <listen_host>127.0.0.1</listen_host>
    <https_port>0</https_port>
    <path>$work/data/</path>
    <openSSL><server>
        <certificateFile>$work/server.crt</certificateFile>
        <privateKeyFile>$work/server.key</privateKeyFile>
        <caConfig>$work/ca.crt</caConfig>
        <verificationMode>relaxed</verificationMode>
    </server></openSSL>
    <users>
        <by_common_name><profile>default</profile><quota>default</quota>
            <ssl_certificates><common_name>covgap_cn</common_name></ssl_certificates></by_common_name>
        <by_subject_alt_name><profile>default</profile><quota>default</quota>
            <ssl_certificates><subject_alt_name>DNS:covgap.san</subject_alt_name></ssl_certificates></by_subject_alt_name>
    </users>
    <profiles><default/></profiles><quotas><default/></quotas>
</clickhouse>
EOF

mkfifo "$work/log"
$CLICKHOUSE_BINARY server --config-file="$work/config.xml" > /dev/null 2> "$work/log" &
pid=$!

port=""
exec 3< "$work/log"
while read -r -u 3 log_line; do
    case "$log_line" in
        *'Listening for https://127.0.0.1:'*) port="${log_line##*:}"; break ;;
    esac
done
# The rest of the log stream is consumed so the server never blocks on a full pipe.
cat <&3 > /dev/null &
if ! [[ "$port" =~ ^[0-9]+$ ]]; then
    echo "FAIL: the server reported no listening HTTPS port"
    exit 1
fi

# What the server answers a request that presents a client certificate and claims a user.
# $1: the name of the certificate, $2: the user, $3: the query.
function answer()
{
    ${CLICKHOUSE_CURL} -sS --cacert "$work/ca.crt" --cert "$work/$1.crt" --key "$work/$1.key" \
        -H 'X-ClickHouse-SSL-Certificate-Auth: on' -H "X-ClickHouse-User: $2" \
        "https://127.0.0.1:$port/" --data-binary "$3"
}

echo "the Common Name of the certificate names the user"
answer with_cn by_common_name "SELECT currentUser()"

echo "no Common Name: the Subject Alt Name names the user"
answer no_cn by_subject_alt_name "SELECT currentUser()"

echo "no Common Name: a user that only a Common Name names is not authenticated"
answer no_cn by_common_name "SELECT currentUser()" | grep -o -m1 AUTHENTICATION_FAILED \
    || echo "the request was authenticated"
