#!/bin/bash
# Generates the certificates for test_reload_ca_certificate:
#   ca1.crt / ca1.key   - first root CA
#   ca2.crt / ca2.key   - second, unrelated root CA
#   cert1.crt / cert1.key - leaf certificate issued by ca1
#   cert2.crt / cert2.key - leaf certificate issued by ca2
# Both leaf certificates are valid for all host names used in the test and carry no extended key usage,
# so they can be used as server, client and Keeper (Raft) certificates.
#   ca.crt, node.crt, node.key - copies of ca1.crt, cert1.crt, cert1.key: the initial content of the files
#   that the configs point to and that the test overwrites to rotate certificates.
#
# And for the certificate revocation tests (`crlFile`):
#   crl_root.crt - root CA, with two intermediate CAs crl_int1 and crl_int2 (their keys are not kept)
#   crl_good, crl_revoked, crl_server (.crt / .key) - leaf certificates issued by crl_int1
#   crl_bad_int (.crt / .key) - leaf certificate issued by crl_int2
# Each of these .crt files holds the leaf and its intermediate CA, crl_server is valid for the same host names as above.
#   crl_initial.pem - the CRLs of crl_root (revokes crl_int2), crl_int1 (revokes crl_revoked) and crl_int2 (revokes nothing)
#   crl_more.pem - the same, but crl_int1 also revokes crl_good and crl_server
#   crl.pem - a copy of crl_initial.pem: the file that `crlFile` points to and that the test overwrites
set -e
cd "$(dirname "${BASH_SOURCE[0]}")"

DAYS=3650

cat > leaf.cnf << 'EOC'
[req]
distinguished_name = dn
prompt = no
[dn]
CN = clickhouse-test
[v3_leaf]
basicConstraints = CA:FALSE
keyUsage = digitalSignature, keyEncipherment
subjectAltName = DNS:localhost, DNS:node, DNS:node1, DNS:node2, DNS:node3, IP:127.0.0.1
EOC

for i in 1 2; do
    openssl req -x509 -newkey rsa:2048 -nodes -batch -sha256 -days $DAYS \
        -subj "/O=ClickHouse Test/CN=Test Root CA $i" -keyout ca$i.key -out ca$i.crt

    openssl req -newkey rsa:2048 -nodes -batch -config leaf.cnf -keyout cert$i.key -out cert$i.csr
    openssl x509 -req -in cert$i.csr -CA ca$i.crt -CAkey ca$i.key -CAcreateserial -sha256 -days $DAYS \
        -extfile leaf.cnf -extensions v3_leaf -out cert$i.crt
    rm -f cert$i.csr ca$i.srl
done

CA_DIR=$(mktemp -d)
trap 'rm -rf "$CA_DIR"' EXIT

cat > "$CA_DIR/v3_ca.cnf" << 'EOC'
[v3_ca]
basicConstraints = critical, CA:TRUE
keyUsage = critical, keyCertSign, cRLSign
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid:always
EOC

# make_ca <name> [<issuing CA>]: a CA with its own `openssl ca` database for revocations and CRLs.
make_ca() {
    if [ -z "$2" ]; then
        openssl req -x509 -newkey rsa:2048 -nodes -batch -sha256 -days $DAYS -subj "/O=ClickHouse Test/CN=Test CRL CA $1" \
            -addext "keyUsage = critical, keyCertSign, cRLSign" -keyout "$CA_DIR/$1.key" -out "$CA_DIR/$1.crt"
    else
        openssl req -newkey rsa:2048 -nodes -batch -subj "/O=ClickHouse Test/CN=Test CRL CA $1" -keyout "$CA_DIR/$1.key" -out "$CA_DIR/$1.csr"
        openssl x509 -req -in "$CA_DIR/$1.csr" -CA "$CA_DIR/$2.crt" -CAkey "$CA_DIR/$2.key" -CAcreateserial -CAserial "$CA_DIR/$2.srl" \
            -sha256 -days $DAYS -extfile "$CA_DIR/v3_ca.cnf" -extensions v3_ca -out "$CA_DIR/$1.crt"
    fi
    touch "$CA_DIR/$1.index"
    echo 01 > "$CA_DIR/$1.crlnumber"
    cat > "$CA_DIR/$1.cnf" << EOC
[ca]
default_ca = ca_default
[ca_default]
database = $CA_DIR/$1.index
crlnumber = $CA_DIR/$1.crlnumber
certificate = $CA_DIR/$1.crt
private_key = $CA_DIR/$1.key
unique_subject = no
default_md = sha256
default_crl_days = $DAYS
EOC
}

# make_leaf <name> <issuing CA>
make_leaf() {
    openssl req -newkey rsa:2048 -nodes -batch -subj "/O=ClickHouse Test/CN=$1" -keyout "$1.key" -out "$CA_DIR/$1.csr"
    openssl x509 -req -in "$CA_DIR/$1.csr" -CA "$CA_DIR/$2.crt" -CAkey "$CA_DIR/$2.key" -CAcreateserial -CAserial "$CA_DIR/$2.srl" \
        -sha256 -days $DAYS -extfile leaf.cnf -extensions v3_leaf -out "$CA_DIR/$1.crt"
    cat "$CA_DIR/$1.crt" "$CA_DIR/$2.crt" > "$1.crt"
}

# revoke <CA> <certificate>
revoke() {
    openssl ca -batch -config "$CA_DIR/$1.cnf" -revoke "$CA_DIR/$2.crt"
}

# crl_bundle <output>: the current CRLs of all three CAs.
crl_bundle() {
    for ca in crl_root crl_int1 crl_int2; do
        openssl ca -batch -config "$CA_DIR/$ca.cnf" -gencrl -out "$CA_DIR/$ca.crl"
    done
    cat "$CA_DIR/crl_root.crl" "$CA_DIR/crl_int1.crl" "$CA_DIR/crl_int2.crl" > "$1"
}

make_ca crl_root
make_ca crl_int1 crl_root
make_ca crl_int2 crl_root
cp "$CA_DIR/crl_root.crt" crl_root.crt

make_leaf crl_good crl_int1
make_leaf crl_revoked crl_int1
make_leaf crl_server crl_int1
make_leaf crl_bad_int crl_int2

revoke crl_root crl_int2
revoke crl_int1 crl_revoked
crl_bundle crl_initial.pem

revoke crl_int1 crl_good
revoke crl_int1 crl_server
crl_bundle crl_more.pem

rm -f leaf.cnf

cp ca1.crt ca.crt
cp cert1.crt node.crt
cp cert1.key node.key
cp crl_initial.pem crl.pem
