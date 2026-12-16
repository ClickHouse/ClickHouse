#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Layers besides Ethernet, IP, TCP and UDP: ARP, PPPoE, EAPOL, ICMP and ICMPv6 messages, IPsec
# headers, the LLC header of a cut BPDU, and IEEE 802.11 management, control and data frames
# behind a radiotap header with its flags. And headers that are not valid but are dissected
# anyway: TCP and IPv4 options with a zero length, a Fragment header of IPv6 with a reserved byte
# that is not zero, and an IPv6 header with a payload length of zero.

DATA_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_pcap"
trap 'rm -rf "$DATA_DIR"' EXIT
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"
python3 "$CUR_DIR/data_pcap/generate.py" "$DATA_DIR"

$CLICKHOUSE_LOCAL -q "
SELECT number, capture_length, link_type, protocols, eth_type, ip_version, ip_protocol, src_addr, dst_addr, src_port, dst_port, tcp_flags, payload
FROM file('$DATA_DIR/layers.pcapng', PCAP)
ORDER BY number FORMAT TSV"

