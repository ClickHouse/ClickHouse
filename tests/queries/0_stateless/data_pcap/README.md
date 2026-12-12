# PCAP test captures

`generate.py <output directory>` creates the captures used by the `*_pcap_*`
tests from self-authored packets. It uses only the Python standard library. Every
test generates them into its own temporary directory, so that concurrent runs of
the tests do not rewrite each other's files.

- `packets.pcap` — classic `pcap`, full packets: TCP, UDP, ICMP, a VLAN-tagged
  TCP packet, a non-first IPv4 fragment, native IPv6 TCP and UDP, and IPv6
  packets behind extension headers (Hop-by-Hop and Routing, Fragment,
  Authentication Header, Shim6).
- `packets.pcapng` — the same packets in a `pcapng` container.
- `truncated.pcap` — the first three packets captured with a snapshot length of
  34 bytes, so `original_length > capture_length`.
- `truncated_headers.pcap` — the IPv6 packet with the Hop-by-Hop and Routing
  chain cut inside the Hop-by-Hop header, inside the Routing header after its
  first byte and after its length byte, and inside the TCP header, and an IPv4 TCP packet cut inside the TCP header, so the
  packets are dissected up to the last header captured completely.
- `truncated_ip.pcap`, `truncated_raw_ip.pcap` — Ethernet frames cut inside the
  IPv4 header, the IPv6 header, and a VLAN tag, and raw IP packets cut inside the
  IPv4 and the IPv6 header, so the packets are dissected up to the Ethernet
  header, if there is one, and the rest is raw.
- `padded.pcap` — a UDP packet with a 4-byte payload in an Ethernet frame padded
  to the 60-byte minimum, so `raw` ends with padding bytes that are not part of
  `payload`.
- `tunnel.pcap` — IPv4 TCP tunneled in IPv6 and IPv6 UDP tunneled in IPv4, so the
  IP columns must describe the outer header and not the tunneled packet.
- `vxlan.pcap` — an untagged Ethernet frame tunneling a VLAN-tagged Ethernet
  frame in VXLAN, so the Ethernet columns and `vlan_id` must describe the outer
  link layer and not the tunneled frame.
- `null.pcap`, `sll.pcap` — an IPv4 TCP packet behind a BSD loopback header
  (`LINKTYPE_NULL`) and an IPv4 UDP packet behind a Linux cooked capture header
  (`LINKTYPE_LINUX_SLL`), link types that are dissected besides Ethernet.
- `truncated_null.pcap`, `truncated_sll.pcap`, `ppi.pcap` — the `null.pcap` and
  `sll.pcap` packets cut inside the IPv4 header, and an Ethernet frame behind a
  PPI header (`LINKTYPE_PPI`) in full and cut inside the IPv4 header, so the
  complete outer headers are kept and the rest is raw.
- `truncated_dot3.pcap` — the IEEE 802.3 frame with `SNAP` from `dot3.pcap` cut
  right after the `SNAP` header and inside the IPv4 header it carries, so the
  `SNAP` header is kept, the rest is raw, and `eth_type` is still `IP`.
- `options.pcap` — IPv4 and TCP headers whose options are the end-of-options
  marker followed by padding, so the payload starts at the captured header
  length, and a non-first IPv6 fragment whose data looks like an extension
  header, so the extension-header chain stops at the Fragment header.
- `truncated_ip_options.pcap` — a raw IPv4 packet whose header has options and
  is cut inside them, after both addresses, so the header is not dissected, but
  the IP columns are taken from its captured bytes.
- `fragments.pcap` — a first IPv4 fragment of a TCP segment and a first IPv6
  fragment of a UDP datagram (fragment offset 0, more fragments), so the
  transport header in them is decoded.
- `dot11.pcap`, `radiotap.pcap` — an IEEE 802.11 data frame carrying an IPv4
  UDP packet behind an LLC header with `SNAP` (`LINKTYPE_IEEE802_11`), and the
  same frame behind a radiotap header (`LINKTYPE_IEEE802_11_RADIOTAP`).
- `null_ipv6.pcap` — complete IPv6 TCP packets behind a BSD loopback header with
  the `AF_INET6` values of NetBSD and OpenBSD (24), FreeBSD (28) and macOS (30),
  in both byte orders, so the transport layer is decoded in each of them.
- `ppi_frames.pcap` — the IEEE 802.3 frame with `SNAP` from `dot3.pcap` and a raw
  IPv4 UDP packet (`LINKTYPE_RAW`) behind a PPI header, so they are dissected
  like the same frames without it.
- `truncated_ppi_raw_ip.pcap` — raw IPv4 and IPv6 packets behind a PPI header
  with `LINKTYPE_RAW`, `LINKTYPE_IPV4` and `LINKTYPE_IPV6`, cut inside the IP
  header after the source address, so the captured IP fields are still filled.
- `dot3_vlan.pcap` — the IEEE 802.3 frame with `SNAP` from `dot3.pcap` behind an
  802.1Q tag, in full and cut inside the IPv4 header, so the length after the
  tag is not taken for an EtherType and the LLC data is dissected.
- `jumbogram.pcap` — an IPv6 UDP jumbogram (RFC 2675) whose length is in the
  Jumbo Payload option of the Hop-by-Hop header, in a frame longer than 65535
  bytes, so the ports and the payload come from the right offsets.
- `radiotap_padding.pcap` — IEEE 802.11 data frames behind a radiotap header
  with the data padding flag (`0x20`), which says that the 802.11 header is
  padded to a multiple of four bytes: a QoS data frame without the flag, the
  same frame with the flag and two bytes of padding, a frame with four
  addresses and two bytes of padding, a QoS data frame with four addresses,
  whose header needs no padding, and the padded QoS data frame cut inside the
  padding.
- `nested_ppi.pcapng`, `nested.pcapng` — packets with 200000 layers nested one
  inside another: PPI headers that each name PPI as the link type of the frame
  they carry, 802.1Q tags in front of an IPv4 packet and in front of an IEEE
  802.3 frame, and MPLS labels, and a packet with 2000 IPv4 headers that each
  carry an IPv4 packet. They are dissected up to a fixed number of layers, and
  the rest is kept raw.
- `mpls_multicast.pcap`, `sll_mpls_multicast.pcap` — MPLS multicast frames
  (EtherType `0x8848`) with two labels in front of an IPv4 packet: complete,
  behind an 802.1Q tag, cut inside the IPv4 header, and in a Linux cooked
  capture. They are dissected like the unicast MPLS frames.
- `nanosecond.pcap`, `big_endian.pcap`, `big_endian_nanosecond.pcap`,
  `modified.pcap`, `version_2_2.pcap` — the variants of the classic `pcap`
  container: timestamps in nanoseconds, a file of a big-endian host, both at
  once, the modified format with a longer record header, and the version 2.2
  with the original length before the captured one. Each has the first two
  packets of `packets.pcap`, the second one cut to 34 bytes.
- `interfaces.pcapng` — a `pcapng` file with everything that is read from the
  container: three interfaces with different link types, units of the
  timestamps (`if_tsresol`) and an offset (`if_tsoffset`), Enhanced Packet
  Blocks, a Simple Packet Block, an obsolete Packet Block, blocks that are
  skipped, and a second section in the other byte order.
- `malformed/` — files that are not valid captures, named by what is wrong with
  them: not a capture at all, cut in the middle of a header, of a record or of a
  block, an unknown version, and lengths that contradict each other or the size
  of the file. Reading any of them is an error.
- `layers.pcapng` — the layers besides Ethernet, IP, TCP and UDP, and headers
  that are cut or not valid, in a capture of three interfaces (Ethernet, IEEE
  802.11 with a radiotap header, IEEE 802.11): ARP, PPPoE, EAPOL, ICMP and ICMPv6
  messages, IPsec headers, TCP and IPv4 options with a zero length, an IPv6
  Fragment header with a reserved byte that is not zero, an IPv6 header with a
  payload length of zero, a cut BPDU, and IEEE 802.11 management, control and
  data frames with the radiotap flags of a frame check sequence.
