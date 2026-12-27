#!/usr/bin/env python3
"""Generate self-authored PCAP fixtures for the `PCAP` format test.

Usage: generate.py <output directory>
"""

import struct
import sys
from pathlib import Path


def ipv4(protocol, payload, flags_and_offset=0x4000):
    """`flags_and_offset` is the raw IPv4 flags/fragment-offset field; 0x4000 is "Don't Fragment"."""
    total_length = 20 + len(payload)
    return (
        bytes.fromhex("4500")
        + struct.pack(">HHH", total_length, 0, flags_and_offset)
        + bytes.fromhex("40")
        + bytes([protocol])
        + bytes.fromhex("0000c0000201c0000202")
        + payload
    )


def ipv6(next_header, payload):
    """IPv6 header (2001:db8::1 -> 2001:db8::2, hop limit 64) followed by `payload`."""
    return (
        bytes.fromhex("60000000")
        + struct.pack(">HBB", len(payload), next_header, 64)
        + bytes.fromhex("20010db8000000000000000000000001")
        + bytes.fromhex("20010db8000000000000000000000002")
        + payload
    )


def ethernet(payload, vlan_id=None, ether_type=0x0800, addresses="00112233445566778899aabb"):
    """Ethernet II carrying IPv4 (or IPv6 with `ether_type` 0x86DD), optionally behind a single 802.1Q tag.

    `addresses` is the destination then the source MAC address, as hex."""
    frame = bytes.fromhex(addresses)
    if vlan_id is not None:
        frame += struct.pack(">HH", 0x8100, vlan_id)
    return frame + struct.pack(">H", ether_type) + payload


tcp = struct.pack(">HHIIBBHHH", 12345, 80, 1, 0, 0x50, 0x18, 1024, 0, 0) + b"GET / HTTP/1.0\\r\\n\\r\\n"
udp = struct.pack(">HHHH", 68, 67, 8, 0)
icmp = bytes.fromhex("0800000000010001")
packets = [ethernet(ipv4(6, tcp)), ethernet(ipv4(17, udp)), ethernet(ipv4(1, icmp))]

# A VLAN-tagged TCP packet: `eth_type` must report the encapsulated protocol
# (`IP`) and not the 802.1Q tag, which is reported by `vlan_id` instead.
packets.append(ethernet(ipv4(6, tcp), vlan_id=42))

# A non-first IPv4 fragment (fragment offset 185, no "more fragments"): the TCP
# header is in another fragment, so the transport layer cannot be decoded, but
# `ip_protocol` still comes from the IPv4 header and reports `TCP`.
packets.append(ethernet(ipv4(6, b"a fragment of a TCP segment", flags_and_offset=185)))

# Native IPv6: a TCP and a UDP packet, so that the IPv6 branch (addresses taken
# from the IPv6 header, `ip_protocol` from the `next header` field, ports from
# the transport layer) is exercised too.
packets.append(ethernet(ipv6(6, tcp), ether_type=0x86DD))
packets.append(ethernet(ipv6(17, udp), ether_type=0x86DD))


def ipv6_extension_header(header_type, next_header, body):
    """A generic IPv6 extension header (`next header`, length in 8-byte units not counting the first 8, body)."""
    assert (2 + len(body)) % 8 == 0
    return bytes([next_header, (2 + len(body)) // 8 - 1]) + body


# IPv6 with an extension-header chain: Hop-by-Hop options (0) then Routing (43)
# before TCP. `ip_protocol` must report the protocol after the chain (`TCP`),
# not the first `next header` value of the fixed header (`HOPOPT`).
hop_by_hop_then_routing = ipv6_extension_header(
    0, 43, bytes.fromhex("010400000000")  # PadN option covering the 6 remaining bytes
) + ipv6_extension_header(
    43, 6, bytes.fromhex("020000000000")  # routing type 2, no segments left
)
packets.append(ethernet(ipv6(0, hop_by_hop_then_routing + tcp), ether_type=0x86DD))

# A non-first IPv6 fragment (Fragment header 44, offset 185, no "more fragments")
# of a UDP datagram: the transport header is in another fragment, so the ports
# cannot be decoded, but the Fragment header still names the protocol (`UDP`).
fragment = bytes([17, 0]) + struct.pack(">HI", 185 << 3, 0x12345678)
packets.append(ethernet(ipv6(44, fragment + b"a fragment of a UDP datagram"), ether_type=0x86DD))

# IPv6 with an Authentication Header (51) before TCP. The AH length field is in
# 4-byte units minus 2 (RFC 4302), unlike the generic 8-byte units, so a reader
# that uses the generic rule looks for the TCP header at the wrong offset.
authentication_header = bytes([6, 4]) + bytes(2) + struct.pack(">II", 0x1000, 1) + bytes(12)  # 24 bytes, 96-bit ICV
packets.append(ethernet(ipv6(51, authentication_header + tcp), ether_type=0x86DD))

# IPv6 with a Shim6 header (140, generic extension-header format per RFC 7045)
# before UDP: the ports come from the UDP header after it.
packets.append(ethernet(ipv6(140, ipv6_extension_header(140, 17, bytes(6)) + udp), ether_type=0x86DD))


def write_pcap(path, records, snaplen=65535, linktype=1):
    """Classic pcap; every record is a (captured bytes, original wire length) pair.

    `linktype` is the link type of the capture, `LINKTYPE_ETHERNET` by default."""
    with path.open("wb") as file:
        file.write(struct.pack("<IHHIIII", 0xA1B2C3D4, 2, 4, 0, 0, snaplen, linktype))
        for number, (packet, wire_length) in enumerate(records):
            file.write(struct.pack("<IIII", 1_700_000_000 + number, 0, len(packet), wire_length))
            file.write(packet)


def write_pcapng(path, records, snaplen=65535, linktype=1):
    """pcapng with a single section, a single interface, and Enhanced Packet Blocks.

    `linktype` is the link type of the interface, `LINKTYPE_ETHERNET` by default."""
    def block(block_type, body):
        total_length = len(body) + 12
        return struct.pack("<II", block_type, total_length) + body + struct.pack("<I", total_length)

    out = block(0x0A0D0D0A, struct.pack("<IHHq", 0x1A2B3C4D, 1, 0, -1))  # Section Header Block
    out += block(0x00000001, struct.pack("<HHI", linktype, 0, snaplen))  # Interface Description Block
    for number, (packet, wire_length) in enumerate(records):
        timestamp = (1_700_000_000 + number) * 1_000_000  # microseconds, the default resolution
        padding = b"\x00" * (-len(packet) % 4)
        out += block(0x00000006, struct.pack("<IIIII", 0, timestamp >> 32, timestamp & 0xFFFFFFFF, len(packet), wire_length) + packet + padding)
    path.write_bytes(out)


out_dir = Path(sys.argv[1])
full = [(packet, len(packet)) for packet in packets]
write_pcap(out_dir / "packets.pcap", full)
write_pcapng(out_dir / "packets.pcapng", full)

# Snapshot length of 34 bytes: Ethernet plus the IPv4 header only, so the
# captured bytes are shorter than the original wire length. Only the untagged,
# unfragmented packets are used, so that 34 bytes cut exactly after the IPv4
# header.
SNAPLEN = 34
truncated = [(packet[:SNAPLEN], len(packet)) for packet in packets[:3]]
write_pcap(out_dir / "truncated.pcap", truncated, snaplen=SNAPLEN)

# Packets cut by the snapshot length inside a header: the IPv6 packet with the
# Hop-by-Hop and Routing chain before TCP, cut inside the Hop-by-Hop header,
# inside the Routing header after its first byte (so its length byte is not
# captured), inside the Routing header after its length byte, and inside the TCP
# header, and an IPv4 TCP packet cut inside the TCP header. The packets are
# dissected up to the last header captured completely, and for IPv6
# `ip_protocol` is the extension header that was cut or, after a complete
# chain, `TCP`.
chain = ethernet(ipv6(0, hop_by_hop_then_routing + tcp), ether_type=0x86DD)
chain_start = 14 + 40
truncated_headers = [(chain[:chain_start + cut], len(chain)) for cut in (4, 8 + 1, 8 + 4, 16 + 4)]
truncated_headers.append((packets[0][:14 + 20 + 4], len(packets[0])))
write_pcap(out_dir / "truncated_headers.pcap", truncated_headers, snaplen=chain_start + 16 + 4)

# Packets cut by the snapshot length before the end of the IP header: Ethernet
# frames cut inside the IPv4 header, inside the IPv6 header, inside a VLAN tag,
# and inside the IPv4 header after a complete VLAN tag, an Ethernet frame with
# only its header captured, and raw IP packets cut inside the IPv4 and the IPv6
# header. Ethernet frames are dissected up to their last complete header (the
# Ethernet header or the VLAN tag) and the rest is raw, but `eth_type` still
# names the protocol from the type field, and `link_type` of a raw IP packet
# is still `IP` or `IPv6`.
vlan_frame = ethernet(ipv4(6, tcp), vlan_id=7)
truncated_ip = [
    (packets[0][:18], len(packets[0])),
    (chain[:14 + 20], len(chain)),
    (vlan_frame[:16], len(vlan_frame)),
    (vlan_frame[:18 + 10], len(vlan_frame)),
    (packets[0][:14], len(packets[0])),
]
write_pcap(out_dir / "truncated_ip.pcap", truncated_ip, snaplen=34)
truncated_raw_ip = [(ipv4(6, tcp)[:10], len(ipv4(6, tcp))), (ipv6(17, udp)[:20], len(ipv6(17, udp)))]
write_pcap(out_dir / "truncated_raw_ip.pcap", truncated_raw_ip, snaplen=20, linktype=101)

# A short Ethernet frame: UDP with a 4-byte payload is 46 bytes, so the sender
# pads it to the 60-byte minimum. The padding is past the IP length and is not
# part of `payload`, so `payload` is not a suffix of `raw` here.
short = ethernet(ipv4(17, struct.pack(">HHHH", 5353, 5353, 12, 0) + b"ping"))
padded = short + b"\xee" * (60 - len(short))
write_pcap(out_dir / "padded.pcap", [(padded, len(padded))])

# Tunnels: IPv4 in IPv6 (next header 4) and IPv6 in IPv4 (protocol 41). The IP
# columns describe the outer header, not the tunneled packet, and the ports are
# not taken from the inner transport layer.
tunnels = [
    ethernet(ipv6(4, ipv4(6, tcp)), ether_type=0x86DD),
    ethernet(ipv4(41, ipv6(17, udp))),
]
write_pcap(out_dir / "tunnel.pcap", [(packet, len(packet)) for packet in tunnels])

# An untagged outer frame tunneling a VLAN-tagged tenant frame in VXLAN (UDP port
# 4789, VNI 100). The Ethernet columns and `vlan_id` describe the outer link layer,
# so `vlan_id` is `NULL` and the MAC addresses are the outer ones, even if the
# inner frame is decoded.
vxlan_header = bytes.fromhex("08000000") + struct.pack(">I", 100 << 8)
inner_frame = ethernet(ipv4(6, tcp), vlan_id=99, addresses="020000000002020000000001")
vxlan_payload = vxlan_header + inner_frame
vxlan = ethernet(ipv4(17, struct.pack(">HHHH", 54321, 4789, 8 + len(vxlan_payload), 0) + vxlan_payload))
write_pcap(out_dir / "vxlan.pcap", [(vxlan, len(vxlan))])

# Raw IP captures have no link-layer header: `LINKTYPE_RAW` (101) carries IPv4
# and IPv6 packets told apart by the version nibble, while `LINKTYPE_IPV4` (228)
# and `LINKTYPE_IPV6` (229) carry only one version each.
raw_ip = [ipv4(6, tcp), ipv6(17, udp), ipv4(1, icmp)]
write_pcap(out_dir / "raw_ip.pcap", [(packet, len(packet)) for packet in raw_ip], linktype=101)
write_pcap(out_dir / "ipv4.pcap", [(ipv4(17, udp), len(ipv4(17, udp)))], linktype=228)
write_pcap(out_dir / "ipv6.pcap", [(ipv6(6, tcp), len(ipv6(6, tcp)))], linktype=229)

# Link types that are dissected other than Ethernet. BSD loopback
# (`LINKTYPE_NULL`, 0) prefixes the packet with a 4-byte address family in the
# byte order of the capturing host, here little-endian `AF_INET` (2). Linux
# cooked capture (`LINKTYPE_LINUX_SLL`, 113) prefixes it with a 16-byte header:
# packet type (unicast to us), ARPHRD type (Ethernet), address length, the
# address padded to 8 bytes, and the EtherType (IPv4).
loopback = struct.pack("<I", 2) + ipv4(6, tcp)
write_pcap(out_dir / "null.pcap", [(loopback, len(loopback))], linktype=0)
sll = struct.pack(">HHH", 0, 1, 6) + bytes.fromhex("0011223344550000") + struct.pack(">H", 0x0800) + ipv4(17, udp)
write_pcap(out_dir / "sll.pcap", [(sll, len(sll))], linktype=113)

# The same packets cut by the snapshot length inside the IPv4 header, and an
# Ethernet frame behind a PPI header (`LINKTYPE_PPI`, 192: version, flags, header
# length and the link type of the carried frame, little-endian) in full and cut
# inside the IPv4 header. The outer headers that were captured completely are
# kept and the rest is raw, as for Ethernet frames.
write_pcap(out_dir / "truncated_null.pcap", [(loopback[:4 + 10], len(loopback))], snaplen=14, linktype=0)
write_pcap(out_dir / "truncated_sll.pcap", [(sll[:16 + 10], len(sll))], snaplen=26, linktype=113)
ppi = struct.pack("<BBHI", 0, 0, 8, 1) + packets[0]
write_pcap(out_dir / "ppi.pcap", [(ppi, len(ppi)), (ppi[:8 + 18], len(ppi))], linktype=192)

# A link type that is not dissected (`LINKTYPE_LINUX_SLL2`, 276): the packet
# still produces a row with the capture metadata and `raw`, but no layer columns.
sll2 = bytes.fromhex("0800000000000001000106") + bytes(9) + ipv4(17, udp)
write_pcap(out_dir / "sll2.pcap", [(sll2, len(sll2))], linktype=276)

# IEEE 802.3 frames: the type field is the length of the frame data (at most
# 1500) and the data starts with an LLC header. With both SAPs 0xAA and control
# 0x03, a SNAP header (OUI 000000, EtherType 0x0800) carries an IPv4 packet; the
# second frame is a plain LLC frame (SAPs 0x42, an STP BPDU) padded to the
# 60-byte minimum. The third frame is Ethernet II for comparison.
def dot3(llc_data, addresses="0180c20000000011223344aa"):
    return bytes.fromhex(addresses) + struct.pack(">H", len(llc_data)) + llc_data


snap_ip = dot3(bytes.fromhex("aaaa03000000") + struct.pack(">H", 0x0800) + ipv4(17, udp))
stp = dot3(bytes.fromhex("424203") + bytes(35))
stp_padded = stp + b"\xee" * (60 - len(stp))
dot3_frames = [snap_ip, stp_padded, ethernet(ipv4(17, udp))]
write_pcap(out_dir / "dot3.pcap", [(packet, len(packet)) for packet in dot3_frames])

# The IEEE 802.3 frame with SNAP cut by the snapshot length right after the SNAP
# header and inside the IPv4 header it carries: the LLC header with SNAP is kept,
# the rest is raw, and `eth_type` still names IP from the SNAP header.
truncated_dot3 = [(snap_ip[:14 + 8], len(snap_ip)), (snap_ip[:14 + 8 + 10], len(snap_ip))]
write_pcap(out_dir / "truncated_dot3.pcap", truncated_dot3, snaplen=32)

# Headers with padding after the end-of-options marker, which a reader must skip
# through the length field of the header (RFC 791, section 3.1, and RFC 9293):
# an IPv4 header with `IHL = 6` whose options are the end-of-options marker and
# three bytes of padding, carrying UDP; an IPv4 TCP packet whose TCP header has
# `data offset = 6` and the same options; and both at once. The payload is `ping`
# in every packet, and the address and port columns are filled.
def ipv4_with_options(protocol, options, payload):
    assert len(options) % 4 == 0
    header_length = 20 + len(options)
    return (
        bytes([0x40 | (header_length // 4), 0])
        + struct.pack(">HHH", header_length + len(payload), 0, 0x4000)
        + bytes.fromhex("40")
        + bytes([protocol])
        + bytes.fromhex("0000c0000201c0000202")
        + options
        + payload
    )


end_of_options = bytes(4)
udp_ping = struct.pack(">HHHH", 5353, 5353, 12, 0) + b"ping"
tcp_ping = struct.pack(">HHIIBBHHH", 12345, 80, 1, 0, 0x60, 0x18, 1024, 0, 0) + end_of_options + b"ping"
padded_options = [
    ethernet(ipv4_with_options(17, end_of_options, udp_ping)),
    ethernet(ipv4(6, tcp_ping)),
    ethernet(ipv4_with_options(6, end_of_options, tcp_ping)),
]

# A non-first IPv6 fragment (offset 2) of a datagram with a Destination Options
# header before UDP: the Fragment header names Destination Options (60), but that
# header is in the first fragment, and the bytes after the Fragment header are
# UDP application data that happen to look like a Destination Options header
# naming TCP. Only the type named by the Fragment header is known.
non_first_fragment = bytes([60, 0]) + struct.pack(">HI", 2 << 3, 0x12345678) + bytes.fromhex("0600000000000000") + b"data"
padded_options.append(ethernet(ipv6(44, non_first_fragment), ether_type=0x86DD))
write_pcap(out_dir / "options.pcap", [(packet, len(packet)) for packet in padded_options])

# A raw IPv4 header with options (`IHL = 6`) cut by the snapshot length inside
# the options, after both addresses: the header is not dissected, but the
# version, the TTL, the protocol and the addresses are in the captured bytes.
ip_with_options = ipv4_with_options(17, end_of_options, udp_ping)
write_pcap(out_dir / "truncated_ip_options.pcap", [(ip_with_options[:22], len(ip_with_options))], snaplen=22, linktype=101)

# First fragments (fragment offset 0, "more fragments" set): the transport
# header is in this fragment, so the ports, the TCP fields, and the part of the
# payload in this fragment are decoded. An IPv4 TCP first fragment, and an IPv6
# UDP first fragment behind a Fragment header (offset 0, M = 1). The UDP length
# names the whole datagram, which is longer than this fragment.
first_fragments = [
    ethernet(ipv4(6, tcp, flags_and_offset=0x2000)),
    ethernet(
        ipv6(44, bytes([17, 0]) + struct.pack(">HI", 1, 0x12345678) + struct.pack(">HHHH", 5353, 5353, 1008, 0) + b"first"),
        ether_type=0x86DD,
    ),
]
write_pcap(out_dir / "fragments.pcap", [(packet, len(packet)) for packet in first_fragments])

# IEEE 802.11 data frames (`LINKTYPE_IEEE802_11`, 105) carrying an IPv4 UDP
# packet behind an LLC header with `SNAP`: frame control (data, From DS),
# duration, three addresses and the sequence control. The same frame behind a
# radiotap header (`LINKTYPE_IEEE802_11_RADIOTAP`, 127: version, padding, header
# length and the bitmask of the present fields, little-endian) with the Flags
# field (no FCS) only.
dot11 = (
    bytes.fromhex("0802")
    + struct.pack("<H", 0)
    + bytes.fromhex("001122334455" "66778899aabb" "ccddeeff0011")
    + struct.pack("<H", 0x10)
    + bytes.fromhex("aaaa03000000")
    + struct.pack(">H", 0x0800)
    + ipv4(17, udp_ping)
)
write_pcap(out_dir / "dot11.pcap", [(dot11, len(dot11))], linktype=105)
radiotap = struct.pack("<BBHI", 0, 0, 9, 0x2) + bytes([0]) + dot11
write_pcap(out_dir / "radiotap.pcap", [(radiotap, len(radiotap))], linktype=127)

# IEEE 802.11 data frames behind a radiotap header whose Flags field has the
# data padding flag (0x20): the capturing driver pads the 802.11 header to a
# multiple of four bytes, and the padding is not part of the carried packet.
# - A QoS data frame with three addresses and no padding flag: the 26-byte
#   header is followed by the LLC header right away.
# - The same frame with the padding flag: two bytes of padding follow the QoS
#   control field.
# - A data frame with four addresses (To DS and From DS) and the padding flag:
#   two bytes of padding follow the fourth address of the 30-byte header.
# - A QoS data frame with four addresses and the padding flag: the 32-byte
#   header needs no padding.
# - The padded QoS frame cut by the snapshot length inside the padding.
def dot11_data(frame_control, llc_padding, qos=False, four_addresses=False):
    frame = (
        bytes.fromhex(frame_control)
        + struct.pack("<H", 0)
        + bytes.fromhex("001122334455" "66778899aabb" "ccddeeff0011")
        + struct.pack("<H", 0x10)
    )
    if four_addresses:
        frame += bytes.fromhex("0a0b0c0d0e0f")
    if qos:
        frame += struct.pack("<H", 0)
    return frame + bytes(llc_padding) + bytes.fromhex("aaaa03000000") + struct.pack(">H", 0x0800) + ipv4(17, udp_ping)


def radiotap_frame(flags, frame):
    return struct.pack("<BBHI", 0, 0, 9, 0x2) + bytes([flags]) + frame


radiotap_padding = [
    radiotap_frame(0x00, dot11_data("8802", 0, qos=True)),
    radiotap_frame(0x20, dot11_data("8802", 2, qos=True)),
    radiotap_frame(0x20, dot11_data("0803", 2, four_addresses=True)),
    radiotap_frame(0x20, dot11_data("8803", 0, qos=True, four_addresses=True)),
]
radiotap_padding_records = [(packet, len(packet)) for packet in radiotap_padding]
radiotap_padding_records.append((radiotap_padding[1][:9 + 26 + 1], len(radiotap_padding[1])))
write_pcap(out_dir / "radiotap_padding.pcap", radiotap_padding_records, linktype=127)

# Packets whose headers nest far deeper than any real packet: every layer takes
# a few bytes, so a packet can name hundreds of thousands of them. They are
# dissected up to a fixed number of layers, and the rest is kept raw.
# - PPI headers (`LINKTYPE_PPI`, 192) that each name PPI as the link type of the
#   frame they carry.
# - 802.1Q tags, followed by an IPv4 UDP packet.
# - MPLS labels without the bottom-of-stack bit, followed by the last label and
#   an IPv4 UDP packet.
# - 802.1Q tags, followed by the length of an IEEE 802.3 frame and LLC data.
# - IPv4 packets that each carry an IPv4 packet (protocol 4).
NESTED_LAYERS = 200_000
ETHERNET_ADDRESSES = bytes.fromhex("00112233445566778899aabb")
nested_ppi = struct.pack("<BBHI", 0, 0, 8, 192) * NESTED_LAYERS + b"\0"
write_pcapng(out_dir / "nested_ppi.pcapng", [(nested_ppi, len(nested_ppi))], snaplen=len(nested_ppi), linktype=192)

nested_ipv4 = ipv4(17, udp)
for _ in range(2000):
    nested_ipv4 = ipv4(4, nested_ipv4)
nested = [
    ETHERNET_ADDRESSES + struct.pack(">HH", 0x8100, 1) * NESTED_LAYERS + struct.pack(">H", 0x0800) + ipv4(17, udp),
    ETHERNET_ADDRESSES + struct.pack(">H", 0x8847) + struct.pack(">I", 0x00010040) * NESTED_LAYERS + struct.pack(">I", 0x00010140) + ipv4(17, udp),
    ETHERNET_ADDRESSES + struct.pack(">HH", 0x8100, 1) * NESTED_LAYERS + struct.pack(">H", 3) + bytes.fromhex("424203"),
    ETHERNET_ADDRESSES + struct.pack(">H", 0x0800) + nested_ipv4,
]
write_pcapng(out_dir / "nested.pcapng", [(packet, len(packet)) for packet in nested], snaplen=max(len(packet) for packet in nested))

# Complete IPv6 TCP packets behind a BSD loopback header with the values of
# `AF_INET6` that are in captures (`LINKTYPE_NULL`): 24 (NetBSD, OpenBSD), 28
# (FreeBSD), 30 (macOS), little-endian, and 30 big-endian, written by a
# big-endian host. The transport layer is decoded in every packet.
loopback_ipv6 = [struct.pack(fmt, family) + ipv6(6, tcp) for fmt, family in (("<I", 24), ("<I", 28), ("<I", 30), (">I", 30))]
write_pcap(out_dir / "null_ipv6.pcap", [(packet, len(packet)) for packet in loopback_ipv6], linktype=0)

# Complete frames behind a PPI header that are dissected like the same frames
# without it: the IEEE 802.3 frame with `SNAP` from `dot3.pcap` (`LINKTYPE_ETHERNET`)
# and a raw IPv4 UDP packet (`LINKTYPE_RAW`, 101, which is not the value of `DLT_RAW`).
ppi_frames = [struct.pack("<BBHI", 0, 0, 8, 1) + snap_ip, struct.pack("<BBHI", 0, 0, 8, 101) + ipv4(17, udp)]
write_pcap(out_dir / "ppi_frames.pcap", [(packet, len(packet)) for packet in ppi_frames], linktype=192)

# Raw IP packets behind a PPI header cut inside the IP header: an IPv4 packet with
# `LINKTYPE_RAW` (101) and `LINKTYPE_IPV4` (228), cut after the source address, and
# an IPv6 packet with `LINKTYPE_IPV6` (229), cut after the source address, so the
# captured IP fields are taken from the bytes the PPI header names as IP.
truncated_ppi_raw_ip = [
    (struct.pack("<BBHI", 0, 0, 8, 101) + ipv4(6, tcp)[:16], 8 + len(ipv4(6, tcp))),
    (struct.pack("<BBHI", 0, 0, 8, 228) + ipv4(6, tcp)[:16], 8 + len(ipv4(6, tcp))),
    (struct.pack("<BBHI", 0, 0, 8, 229) + ipv6(17, udp)[:24], 8 + len(ipv6(17, udp))),
]
write_pcap(out_dir / "truncated_ppi_raw_ip.pcap", truncated_ppi_raw_ip, snaplen=32, linktype=192)

# The IEEE 802.3 frame with SNAP from `dot3.pcap` behind an 802.1Q tag (VLAN 42),
# in full and cut by the snapshot length inside the IPv4 header it carries: the
# length after the tag is not an EtherType, so the LLC data is dissected like in
# an untagged IEEE 802.3 frame.
snap_ip_vlan = snap_ip[:12] + struct.pack(">HH", 0x8100, 42) + snap_ip[12:]
dot3_vlan = [(snap_ip_vlan, len(snap_ip_vlan)), (snap_ip_vlan[:14 + 4 + 8 + 10], len(snap_ip_vlan))]
write_pcap(out_dir / "dot3_vlan.pcap", dot3_vlan)

# An IPv6 jumbogram (RFC 2675): the payload length of the fixed header is 0, and
# the Jumbo Payload option of the Hop-by-Hop header carries the length of the
# payload (8 bytes of Hop-by-Hop, 8 bytes of UDP header and 65536 bytes of UDP
# payload). The UDP length field is 0 as well. The frame is longer than 65535
# bytes, so the capture has a larger snapshot length.
jumbo_payload = bytes(range(256)) * 256
jumbo_hop_by_hop = bytes([17, 0]) + bytes.fromhex("c204") + struct.pack(">I", 8 + 8 + len(jumbo_payload))
jumbo_udp = struct.pack(">HHHH", 5353, 5353, 0, 0xD9FD) + jumbo_payload
jumbogram = ethernet(
    bytes.fromhex("60000000")
    + struct.pack(">HBB", 0, 0, 64)
    + bytes.fromhex("20010db8000000000000000000000001")
    + bytes.fromhex("20010db8000000000000000000000002")
    + jumbo_hop_by_hop
    + jumbo_udp,
    ether_type=0x86DD,
)
write_pcap(out_dir / "jumbogram.pcap", [(jumbogram, len(jumbogram))], snaplen=262144)

# MPLS frames cut by the snapshot length: two labels (16 and 17, the second with
# the bottom-of-stack bit) in front of an IPv4 packet cut inside its header,
# the same behind an 802.1Q tag (VLAN 7) in front of an IPv6 packet, the label
# stack cut inside its second label, and an IPv4 packet behind the labels in a
# Linux cooked capture. The complete labels are kept, the rest is raw, and the
# captured fields of the cut IP header are still filled.
mpls_labels = struct.pack(">II", (16 << 12) | 64, (17 << 12) | 0x100 | 64)
mpls_ipv4 = ethernet(mpls_labels + ipv4(6, tcp), ether_type=0x8847)
mpls_ipv6 = ethernet(mpls_labels + ipv6(17, udp), vlan_id=7, ether_type=0x8847)
truncated_mpls = [
    (mpls_ipv4[:14 + 8 + 16], len(mpls_ipv4)),
    (mpls_ipv6[:18 + 8 + 24], len(mpls_ipv6)),
    (mpls_ipv4[:14 + 6], len(mpls_ipv4)),
]
write_pcap(out_dir / "truncated_mpls.pcap", truncated_mpls, snaplen=50)
sll_mpls = struct.pack(">HHH", 0, 1, 6) + bytes.fromhex("0011223344550000") + struct.pack(">H", 0x8847) + mpls_labels + ipv4(17, udp)
write_pcap(out_dir / "truncated_sll_mpls.pcap", [(sll_mpls[:16 + 8 + 16], len(sll_mpls))], snaplen=40, linktype=113)

# MPLS multicast frames (EtherType 0x8848) with the same two labels: a complete
# IPv4 packet behind them, the same behind an 802.1Q tag (VLAN 7), the same in a
# Linux cooked capture, and the first frame cut inside the IPv4 header. They are
# dissected like the unicast MPLS frames above.
mpls_multicast_ipv4 = ethernet(mpls_labels + ipv4(6, tcp), ether_type=0x8848)
mpls_multicast_vlan_ipv4 = ethernet(mpls_labels + ipv4(17, udp), vlan_id=7, ether_type=0x8848)
mpls_multicast = [
    (mpls_multicast_ipv4, len(mpls_multicast_ipv4)),
    (mpls_multicast_vlan_ipv4, len(mpls_multicast_vlan_ipv4)),
    (mpls_multicast_ipv4[:14 + 8 + 16], len(mpls_multicast_ipv4)),
]
write_pcap(out_dir / "mpls_multicast.pcap", mpls_multicast)
sll_mpls_multicast = struct.pack(">HHH", 0, 1, 6) + bytes.fromhex("0011223344550000") + struct.pack(">H", 0x8848) + mpls_labels + ipv4(17, udp)
write_pcap(out_dir / "sll_mpls_multicast.pcap", [(sll_mpls_multicast, len(sll_mpls_multicast))], linktype=113)


# The variants of the classic pcap container: timestamps in nanoseconds (the
# magic number 0xA1B23C4D), a file written by a big-endian host, both at once,
# the modified format (the magic number 0xA1B2CD34), whose record header has
# eight more bytes, and the version 2.2, whose record header has the original
# length before the captured one. The records are the first two packets of
# `packets.pcap`, the second one cut to 34 bytes.
def write_pcap_variant(path, byte_order, magic, version=(2, 4), nanoseconds=False, record_extra=b"", original_length_first=False):
    records = [(packets[0], len(packets[0])), (packets[1][:34], len(packets[1]))]
    with path.open("wb") as file:
        file.write(struct.pack(byte_order + "IHHIIII", magic, version[0], version[1], 0, 0, 65535, 1))
        for number, (packet, wire_length) in enumerate(records):
            fraction = 123456789 + number if nanoseconds else 123456 + number
            lengths = (wire_length, len(packet)) if original_length_first else (len(packet), wire_length)
            file.write(struct.pack(byte_order + "IIII", 1_700_000_000 + number, fraction, *lengths))
            file.write(record_extra)
            file.write(packet)


write_pcap_variant(out_dir / "nanosecond.pcap", "<", 0xA1B23C4D, nanoseconds=True)
write_pcap_variant(out_dir / "big_endian.pcap", ">", 0xA1B2C3D4)
write_pcap_variant(out_dir / "big_endian_nanosecond.pcap", ">", 0xA1B23C4D, nanoseconds=True)
write_pcap_variant(out_dir / "modified.pcap", "<", 0xA1B2CD34, record_extra=struct.pack("<IHBB", 2, 0x0800, 0, 0))
write_pcap_variant(out_dir / "version_2_2.pcap", "<", 0xA1B2C3D4, version=(2, 2), original_length_first=True)


# The blocks of the pcapng container. `byte_order` is the byte order of the
# section, `<` or `>`.
def pcapng_block(byte_order, block_type, body):
    body += b"\0" * (-len(body) % 4)
    total_length = len(body) + 12
    return struct.pack(byte_order + "II", block_type, total_length) + body + struct.pack(byte_order + "I", total_length)


def pcapng_option(byte_order, code, value):
    return struct.pack(byte_order + "HH", code, len(value)) + value + b"\0" * (-len(value) % 4)


def pcapng_section_header(byte_order, options=b"", version=(1, 0)):
    return pcapng_block(byte_order, 0x0A0D0D0A, struct.pack(byte_order + "IHHq", 0x1A2B3C4D, version[0], version[1], -1) + options)


def pcapng_interface(byte_order, linktype, snaplen=0, options=b""):
    return pcapng_block(byte_order, 1, struct.pack(byte_order + "HHI", linktype, 0, snaplen) + options)


def pcapng_enhanced_packet(byte_order, interface, timestamp, packet, wire_length=None, options=b""):
    wire_length = len(packet) if wire_length is None else wire_length
    return pcapng_block(
        byte_order,
        6,
        struct.pack(byte_order + "IIIII", interface, timestamp >> 32, timestamp & 0xFFFFFFFF, len(packet), wire_length)
        + packet
        + b"\0" * (-len(packet) % 4)
        + options,
    )


# A pcapng file with everything that is read from the container:
# - A section with three interfaces of different link types, with different
#   units of the timestamps: Ethernet with a snapshot length of 60 bytes and the
#   default unit, a microsecond; raw IP with nanoseconds (`if_tsresol` 9) and an
#   offset of 1700000000 seconds (`if_tsoffset`); Linux cooked capture with
#   1/1024 of a second (`if_tsresol` 0x8A, a power of two).
# - An Enhanced Packet Block of every interface, the last one with an option
#   after the packet.
# - A Simple Packet Block, which is a packet of the first interface without a
#   timestamp and without a captured length: it is the original length cut to
#   the snapshot length of the interface.
# - An obsolete Packet Block, with a 16-bit interface number.
# - The blocks that are skipped: Name Resolution, Interface Statistics, and a
#   Custom Block.
# - A second section in the other byte order, whose interfaces are numbered from
#   zero again: one interface, raw IPv6, in milliseconds (`if_tsresol` 3).
pcapng_end_of_options = bytes(4)
interfaces_pcapng = pcapng_section_header("<", pcapng_option("<", 4, b"generate.py") + pcapng_end_of_options)
interfaces_pcapng += pcapng_interface("<", 1, 60, pcapng_option("<", 2, b"eth0") + pcapng_end_of_options)
interfaces_pcapng += pcapng_interface(
    "<", 101, 0, pcapng_option("<", 9, bytes([9])) + pcapng_option("<", 14, struct.pack("<q", 1_700_000_000)) + pcapng_end_of_options
)
interfaces_pcapng += pcapng_interface("<", 113, 0, pcapng_option("<", 9, bytes([0x8A])))
interfaces_pcapng += pcapng_block("<", 4, struct.pack("<HH", 0, 0))
interfaces_pcapng += pcapng_enhanced_packet("<", 0, 1_700_000_000_123_456, packets[1])
interfaces_pcapng += pcapng_enhanced_packet("<", 1, 1_123_456_789, ipv4(17, udp))
interfaces_pcapng += pcapng_enhanced_packet(
    "<", 2, 1_700_000_002 * 1024 + 512, sll, options=pcapng_option("<", 2, struct.pack("<I", 1)) + pcapng_end_of_options
)
interfaces_pcapng += pcapng_block("<", 3, struct.pack("<I", len(packets[0])) + packets[0][:60])
interfaces_pcapng += pcapng_block(
    "<", 2, struct.pack("<HHIIII", 1, 0, 0, 2_000_000_001, len(ipv4(6, tcp)), len(ipv4(6, tcp))) + ipv4(6, tcp)
)
interfaces_pcapng += pcapng_block("<", 5, struct.pack("<III", 0, 0, 0))
interfaces_pcapng += pcapng_block("<", 0x00000BAD, struct.pack("<I", 32473) + b"skipped")
interfaces_pcapng += pcapng_section_header(">")
interfaces_pcapng += pcapng_interface(">", 229, 0, pcapng_option(">", 9, bytes([3])) + pcapng_end_of_options)
interfaces_pcapng += pcapng_enhanced_packet(">", 0, 1_700_000_003_250, ipv6(17, udp))
(out_dir / "interfaces.pcapng").write_bytes(interfaces_pcapng)

# Files that are not valid captures; reading any of them is an error. They are
# in a directory of their own, with a name for what is wrong with each.
packets_pcap = (out_dir / "packets.pcap").read_bytes()
packets_pcapng = (out_dir / "packets.pcapng").read_bytes()
pcap_header = struct.pack("<IHHIIII", 0xA1B2C3D4, 2, 4, 0, 0, 65535, 1)
pcapng_header = pcapng_section_header("<") + pcapng_interface("<", 1)
malformed = {
    # Neither of the two formats, and a file shorter than the magic number.
    "not_a_capture.pcap": b"this is not a capture file",
    "shorter_than_magic.pcap": b"\xd4\xc3",
    # The file ends inside the file header, inside the header of a record, and
    # inside the bytes of a packet.
    "cut_file_header.pcap": packets_pcap[:10],
    "cut_record_header.pcap": packets_pcap[:24 + 8],
    "cut_packet.pcap": packets_pcap[:-5],
    "unsupported_version.pcap": struct.pack("<IHHIIII", 0xA1B2C3D4, 3, 0, 0, 0, 65535, 1),
    # A record that claims two gigabytes of captured bytes.
    "huge_packet.pcap": pcap_header + struct.pack("<IIII", 0, 0, 0x7FFFFFFF, 0x7FFFFFFF) + bytes(64),
    # The file ends inside a block, and inside the header of a block.
    "cut_block.pcapng": packets_pcapng[:-6],
    "cut_block_header.pcapng": pcapng_header + struct.pack("<I", 6),
    # The length at the end of a block differs from the length at its start.
    "length_mismatch.pcapng": packets_pcapng[:-4] + struct.pack("<I", 12),
    # A packet of an interface that the section does not have.
    "unknown_interface.pcapng": pcapng_header + pcapng_enhanced_packet("<", 5, 0, packets[0]),
    # A block shorter than its type and its two lengths.
    "invalid_block_length.pcapng": pcapng_header + struct.pack("<II", 6, 10) + bytes(8),
    "invalid_byte_order_magic.pcapng": struct.pack("<IIIHHqI", 0x0A0D0D0A, 28, 0x11223344, 1, 0, -1, 28),
    "unsupported_version.pcapng": pcapng_section_header("<", version=(2, 0)),
    # A packet whose captured length is more than its block has.
    "packet_past_block.pcapng": pcapng_header + pcapng_block("<", 6, struct.pack("<IIIII", 0, 0, 0, 100, 100) + bytes(8)),
    # An option of an interface that is longer than the rest of its block.
    "cut_option.pcapng": pcapng_section_header("<") + pcapng_interface("<", 1, 0, struct.pack("<HH", 2, 100) + b"eth0"),
    # A Simple Packet Block with bytes after the padding of its packet: it has
    # no options, so they are not valid.
    "simple_packet_past_padding.pcapng": pcapng_header + pcapng_block("<", 3, struct.pack("<I", 5) + bytes(5) + bytes(3) + bytes(4)),
}
(out_dir / "malformed").mkdir(exist_ok=True)
for name, contents in malformed.items():
    (out_dir / "malformed" / name).write_bytes(contents)


# Layers besides Ethernet, IP, TCP and UDP, and headers that are cut or not
# valid, in a pcapng file with an interface of every link type that is needed:
# Ethernet (0), IEEE 802.11 with a radiotap header (1), and IEEE 802.11 (2).
def tcp_with_options(options):
    assert len(options) % 4 == 0
    return struct.pack(">HHIIBBHHH", 12345, 80, 1, 0, (5 + len(options) // 4) << 4, 0x18, 1024, 0, 0) + options + b"ping"


dot11_addresses = bytes.fromhex("001122334455" "66778899aabb" "ccddeeff0011")
dot11_data_header = bytes.fromhex("0802") + struct.pack("<H", 0) + dot11_addresses + struct.pack("<H", 0x10)
dot11_management_header = struct.pack("<H", 0) + dot11_addresses + struct.pack("<H", 0x10)
snap_ip_header = bytes.fromhex("aaaa03000000") + struct.pack(">H", 0x0800)
neighbor_solicitation = (
    bytes([135, 0, 0, 0]) + bytes(4) + bytes.fromhex("20010db8000000000000000000000002") + bytes.fromhex("0101001122334455")
)
zero_payload_length = ipv6(6, tcp)[:4] + bytes(2) + ipv6(6, tcp)[6:]

layers = [
    # An ARP request in a frame padded to 60 bytes: the padding is raw.
    (0, ethernet(bytes.fromhex("0001080006040001" "001122334455" "c0000201" "000000000000" "c0000202") + bytes(18), ether_type=0x0806)),
    # A PPPoE session packet, which carries a PPP frame, and a PPPoE discovery
    # packet, which is a list of tags. Neither is dissected past the header.
    (0, ethernet(struct.pack(">BBHH", 0x11, 0, 1, 30) + bytes.fromhex("0021") + ipv4(17, udp), ether_type=0x8864)),
    (0, ethernet(struct.pack(">BBHH", 0x11, 9, 0, 4) + bytes.fromhex("01010000"), ether_type=0x8863)),
    # An EAPOL Start packet.
    (0, ethernet(bytes.fromhex("01010000"), ether_type=0x888E)),
    # An ICMP echo request with data, which is raw.
    (0, ethernet(ipv4(1, icmp + b"ping"))),
    # An ICMPv6 Neighbor Solicitation with an option, which is a part of the
    # message, and an echo request with data, which is raw.
    (0, ethernet(ipv6(58, neighbor_solicitation), ether_type=0x86DD)),
    (0, ethernet(ipv6(58, bytes([128, 0, 0, 0, 0, 1, 0, 1]) + b"ping"), ether_type=0x86DD)),
    # IPsec inside IPv4: an Authentication Header before TCP, and an
    # Encapsulating Security Payload, whose data is encrypted.
    (0, ethernet(ipv4(51, authentication_header + tcp))),
    (0, ethernet(ipv4(50, struct.pack(">II", 0x1000, 1) + bytes(16)))),
    # A TCP header with an option whose length is zero, and an IPv4 header with
    # such an option: the options are not validated.
    (0, ethernet(ipv4(6, tcp_with_options(bytes.fromhex("02000000"))))),
    (0, ethernet(ipv4_with_options(6, bytes.fromhex("07000000"), tcp_with_options(b"")))),
    # A first IPv6 fragment whose Fragment header has a reserved byte that is
    # not zero: the header is eight bytes in any case.
    (0, ethernet(ipv6(44, bytes([17, 0x17]) + struct.pack(">HI", 1, 0x12345678) + udp_ping), ether_type=0x86DD)),
    # An IPv6 packet with a payload length of zero, as it is captured with TCP
    # segmentation offload: the length does not bound anything.
    (0, ethernet(zero_payload_length, ether_type=0x86DD)),
    # An IEEE 802.3 frame with a BPDU that was cut: the LLC header is kept.
    (0, dot3(bytes.fromhex("424203") + bytes(35))[:14 + 3 + 10]),
    # An IPv4 packet of an unknown protocol without data, in a frame padded to
    # 60 bytes: the padding is not a layer.
    (0, ethernet(ipv4(253, b"") + bytes(26))),
    # A beacon and a disassociation frame behind a radiotap header.
    (1, radiotap_frame(0, bytes.fromhex("8000") + dot11_management_header + bytes(12) + bytes.fromhex("000474657374"))),
    (1, radiotap_frame(0, bytes.fromhex("a000") + dot11_management_header + struct.pack("<H", 3))),
    # A data frame cut inside the 802.11 header, and a QoS data frame cut inside
    # the IPv4 header.
    (1, radiotap_frame(0, dot11_data_header[:20])),
    (1, radiotap_frame(0, dot11_data("8802", 0, qos=True)[: 26 + 8 + 16])),
    # The radiotap flag of a frame check sequence at the end of the frame
    # (0x10): an acknowledgement and the four bytes of the sequence, which are
    # not a layer; a data frame that has only an LLC header before them; the
    # same frame without the flag, where the four bytes are raw; and a frame
    # that failed the check (0x40).
    (1, radiotap_frame(0x10, bytes.fromhex("d400") + struct.pack("<H", 0) + bytes.fromhex("001122334455") + bytes(4))),
    (1, radiotap_frame(0x10, dot11_data_header + bytes.fromhex("f0f003") + bytes(4))),
    (1, radiotap_frame(0, dot11_data_header + bytes.fromhex("f0f003") + bytes(4))),
    (1, radiotap_frame(0x50, dot11_data("0802", 0) + bytes(4))),
    # An encrypted data frame: the Protected flag of the frame control.
    (1, radiotap_frame(0, bytes.fromhex("0842") + dot11_data_header[2:] + bytes(32))),
    # A data frame whose LLC header is not SNAP: a BPDU. A request to send.
    (2, dot11_data_header + bytes.fromhex("424203") + bytes(35)),
    (2, bytes.fromhex("b400") + struct.pack("<H", 0) + bytes.fromhex("001122334455" "66778899aabb")),
]
layers_pcapng = pcapng_section_header("<") + pcapng_interface("<", 1) + pcapng_interface("<", 127) + pcapng_interface("<", 105)
for number, (interface, packet) in enumerate(layers):
    layers_pcapng += pcapng_enhanced_packet("<", interface, (1_700_000_000 + number) * 1_000_000, packet)
(out_dir / "layers.pcapng").write_bytes(layers_pcapng)
