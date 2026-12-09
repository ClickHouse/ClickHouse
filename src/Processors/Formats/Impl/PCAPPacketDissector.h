#pragma once

#include <base/types.h>

#include <array>
#include <optional>
#include <string_view>

namespace DB
{

/// The headers of a captured frame, from the link layer to the transport layer, as the columns of
/// the `PCAP` format show them. All the pointers and views point into the frame.
struct PCAPDissectedPacket
{
    /// The contents of a packet choose how many layers it has: an 802.1Q tag can be followed by
    /// another tag, an IPv4 packet can carry an IPv4 packet, and so on, and a header takes only a
    /// few bytes. At most this many layers are dissected, which is far more than real traffic
    /// has, and the rest of the frame is kept as one more layer, `RAW`.
    static constexpr size_t max_layers = 64;

    /// The names of the layers, from the link layer inwards.
    std::array<std::string_view, max_layers + 1> protocols;
    size_t num_protocols = 0;

    /// The name of the outermost layer.
    std::string_view link_type;

    /// The addresses of the outermost Ethernet II or IEEE 802.3 header, six bytes each, or
    /// `nullptr` when the link layer is not Ethernet.
    const char * eth_src = nullptr;
    const char * eth_dst = nullptr;
    /// The name of the protocol carried by the outermost Ethernet frame, behind its 802.1Q tags
    /// and its `SNAP` header.
    std::string_view eth_type;
    /// The identifier of the 802.1Q tag right after the outermost link-layer header.
    std::optional<UInt16> vlan_id;

    /// The outermost IP header: the version (4 or 6, zero when there is no IP header), and the
    /// fields that were captured. An address is four bytes for IPv4 and 16 bytes for IPv6.
    UInt8 ip_version = 0;
    const char * src_addr = nullptr;
    const char * dst_addr = nullptr;
    /// The protocol carried by the IP packet: the `protocol` field of IPv4, or the `next header`
    /// field after the extension headers of IPv6.
    std::optional<UInt8> ip_protocol;
    std::optional<UInt8> ip_ttl;

    /// The TCP or UDP header directly inside the outermost IP header.
    bool has_ports = false;
    UInt16 src_port = 0;
    UInt16 dst_port = 0;
    bool has_tcp = false;
    UInt8 tcp_flags = 0;
    UInt32 tcp_seq = 0;
    UInt32 tcp_ack = 0;
    /// The bytes carried by that TCP or UDP header.
    std::string_view payload;
};

/// Dissects a captured frame. `link_type` is the `LINKTYPE_` value of the capture, which says what
/// the frame starts with. The frame can be cut at any byte by the snapshot length of the capture
/// and can hold anything at all: it is dissected up to the last header that is complete and
/// valid, and nothing is read past its end. `original_length` is the size of the frame on the
/// wire, which tells how much of a trailer of the frame, such as a frame check sequence, was cut.
PCAPDissectedPacket dissectPCAPPacket(UInt32 link_type, std::string_view frame, UInt32 original_length);

/// The name of an IANA protocol number, as found in the `protocol` field of IPv4 or in a
/// `next header` field of IPv6. The numbers without a well-known name are rendered in decimal.
std::string_view getPCAPIPProtocolName(UInt8 protocol);

}
