#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the PCAP format requires libtins/libpcap, which are not built in fasttest (ENABLE_LIBRARIES=0).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# MPLS multicast frames (EtherType 0x8848) are dissected like the unicast MPLS frames:
# complete ones, behind an 802.1Q tag, in a Linux cooked capture, and cut by the snapshot length.

DATA_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_pcap"
trap 'rm -rf "$DATA_DIR"' EXIT
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"
python3 "$CUR_DIR/data_pcap/generate.py" "$DATA_DIR"

for f in mpls_multicast.pcap sll_mpls_multicast.pcap; do
    $CLICKHOUSE_LOCAL -q "
    SELECT '$f', number, capture_length, link_type, protocols, eth_type, vlan_id, ip_version, ip_ttl, ip_protocol, src_addr, dst_addr, src_port, dst_port
    FROM file('$DATA_DIR/$f', PCAP)
    ORDER BY number FORMAT TSV"
done
