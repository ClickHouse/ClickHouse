#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the PCAP format requires libtins/libpcap, which are not built in fasttest (ENABLE_LIBRARIES=0).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# MPLS frames cut by the snapshot length inside the IP header or inside the label stack:
# the complete MPLS labels are kept, the rest is raw, and the captured IP fields are still filled.

DATA_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_pcap"
trap 'rm -rf "$DATA_DIR"' EXIT
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"
python3 "$CUR_DIR/data_pcap/generate.py" "$DATA_DIR"

for f in truncated_mpls.pcap truncated_sll_mpls.pcap; do
    $CLICKHOUSE_LOCAL -q "
    SELECT '$f', number, capture_length, link_type, protocols, eth_type, vlan_id, ip_version, ip_ttl, ip_protocol, src_addr, length(raw)
    FROM file('$DATA_DIR/$f', PCAP)
    ORDER BY number FORMAT TSV"
done
