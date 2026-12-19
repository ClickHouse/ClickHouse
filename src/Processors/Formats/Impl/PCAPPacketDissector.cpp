#include <Processors/Formats/Impl/PCAPPacketDissector.h>

#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <optional>
#include <utility>

namespace DB
{

namespace
{

/// The `LINKTYPE_` values of the link types that are dissected (https://www.tcpdump.org/linktypes.html).
constexpr UInt32 linktype_null = 0;
constexpr UInt32 linktype_ethernet = 1;
/// The value that `DLT_RAW` has on most systems; some tools write it instead of `LINKTYPE_RAW`.
constexpr UInt32 linktype_raw_legacy = 12;
constexpr UInt32 linktype_raw = 101;
constexpr UInt32 linktype_ieee802_11 = 105;
constexpr UInt32 linktype_linux_sll = 113;
constexpr UInt32 linktype_ieee802_11_radiotap = 127;
constexpr UInt32 linktype_ppi = 192;
constexpr UInt32 linktype_ipv4 = 228;
constexpr UInt32 linktype_ipv6 = 229;

constexpr UInt16 ethertype_ipv4 = 0x0800;
constexpr UInt16 ethertype_arp = 0x0806;
constexpr UInt16 ethertype_vlan = 0x8100;
constexpr UInt16 ethertype_ipv6 = 0x86DD;
constexpr UInt16 ethertype_mpls = 0x8847;
constexpr UInt16 ethertype_mpls_multicast = 0x8848;
constexpr UInt16 ethertype_pppoe_discovery = 0x8863;
constexpr UInt16 ethertype_pppoe_session = 0x8864;
constexpr UInt16 ethertype_eapol = 0x888E;
constexpr UInt16 ethertype_qinq = 0x88A8;
constexpr UInt16 ethertype_old_qinq = 0x9100;

/// A type field of an Ethernet header or of an 802.1Q tag with a value up to this one is the
/// length of the data of an IEEE 802.3 frame, which starts with an LLC header.
constexpr UInt16 max_ieee802_3_length = 1500;

constexpr UInt8 ip_protocol_hop_by_hop = 0;
constexpr UInt8 ip_protocol_icmp = 1;
constexpr UInt8 ip_protocol_ipv4 = 4;
constexpr UInt8 ip_protocol_tcp = 6;
constexpr UInt8 ip_protocol_udp = 17;
constexpr UInt8 ip_protocol_ipv6 = 41;
constexpr UInt8 ip_protocol_routing = 43;
constexpr UInt8 ip_protocol_fragment = 44;
constexpr UInt8 ip_protocol_esp = 50;
constexpr UInt8 ip_protocol_ah = 51;
constexpr UInt8 ip_protocol_icmpv6 = 58;
constexpr UInt8 ip_protocol_destination_options = 60;
constexpr UInt8 ip_protocol_mobility = 135;
constexpr UInt8 ip_protocol_hip = 139;
constexpr UInt8 ip_protocol_shim6 = 140;

/// The IPv6 extension headers (RFC 8200 and RFC 7045). `No Next Header` (59) and `ESP` (50) end
/// the chain of the extension headers, so they are not listed here.
bool isIPv6ExtensionHeader(UInt8 header)
{
    switch (header)
    {
        case ip_protocol_hop_by_hop:
        case ip_protocol_routing:
        case ip_protocol_fragment:
        case ip_protocol_ah:
        case ip_protocol_destination_options:
        case ip_protocol_mobility:
        case ip_protocol_hip:
        case ip_protocol_shim6:
            return true;
        default:
            return false;
    }
}

/// The name of the protocol that an EtherType names, or an empty name for an 802.1Q tag, which
/// names no protocol by itself, and for the values that are not dissected.
std::string_view getEtherTypeName(UInt16 ether_type)
{
    switch (ether_type)
    {
        case ethertype_ipv4: return "IP";
        case ethertype_ipv6: return "IPv6";
        case ethertype_arp: return "ARP";
        case ethertype_mpls:
        case ethertype_mpls_multicast: return "MPLS";
        case ethertype_pppoe_discovery:
        case ethertype_pppoe_session: return "PPPOE";
        case ethertype_eapol: return "EAPOL";
        default: return {};
    }
}

/// The decimal texts of all the values of a byte.
struct DecimalNames
{
    std::array<std::array<char, 3>, 256> texts{};
    std::array<UInt8, 256> sizes{};

    constexpr DecimalNames()
    {
        for (size_t value = 0; value < texts.size(); ++value)
        {
            size_t size = value >= 100 ? 3 : (value >= 10 ? 2 : 1);
            sizes[value] = static_cast<UInt8>(size);
            size_t rest = value;
            while (size != 0)
            {
                --size;
                texts[value][size] = static_cast<char>('0' + rest % 10);
                rest /= 10;
            }
        }
    }
};

constexpr DecimalNames decimal_names;

/// Dissects one frame: walks its headers from the link layer inwards, without recursion, and
/// fills the result along the way.
class Dissector
{
public:
    Dissector(std::string_view frame, UInt32 original_length)
        : data(frame.data())
        , end(frame.size())
        , num_bytes_not_captured(original_length > frame.size() ? original_length - frame.size() : 0)
    {
    }

    PCAPDissectedPacket dissect(UInt32 link_type)
    {
        Next next = getNextOfLinkType(link_type);
        while (next != Next::End && pos < end)
        {
            /// The limit on the number of the layers: the rest of the frame is kept raw.
            if (result.num_protocols == PCAPDissectedPacket::max_layers)
                next = Next::Raw;

            const bool is_directly_inside_outermost_ip = std::exchange(next_is_directly_inside_outermost_ip, false);
            next = dissectLayer(next, is_directly_inside_outermost_ip);
        }

        /// A frame whose outermost header cannot be dissected is one raw layer, even when it is empty.
        if (result.num_protocols == 0)
            push(Layer::Raw, "RAW");

        result.link_type = link_type_of_cut_ip_packet.empty() ? result.protocols[0] : link_type_of_cut_ip_packet;
        fillEthernetType();
        return result;
    }

private:
    /// What the bytes at `pos` are, according to the header before them.
    enum class Next : UInt8
    {
        /// Nothing more is dissected and nothing more is listed.
        End,
        /// Bytes that are not dissected: they are listed as one layer, `RAW`.
        Raw,
        Ethernet,
        LLC,
        STP,
        Dot1Q,
        MPLS,
        LinuxCooked,
        Loopback,
        PPI,
        Radiotap,
        Dot11,
        ARP,
        PPPoE,
        EAPOL,
        IPv4,
        IPv6,
        AH,
        ESP,
        TCP,
        UDP,
        ICMP,
        ICMPv6,
    };

    /// The layers that `fillEthernetType` tells apart.
    enum class Layer : UInt8
    {
        Other,
        Raw,
        Ethernet,
        Dot1Q,
        SNAP,
    };

    struct LayerInfo
    {
        Layer layer = Layer::Other;
        /// The type field of an Ethernet II header, an 802.1Q tag or a `SNAP` header: an EtherType.
        UInt16 ether_type = 0;
    };

    PCAPDissectedPacket result;
    std::array<LayerInfo, PCAPDissectedPacket::max_layers + 1> layers;

    const char * data;
    /// The offset of the first byte that is not dissected yet.
    size_t pos = 0;
    /// The end of the bytes that belong to the innermost dissected layer. The length field of a
    /// header moves it back: the bytes after an IP packet in an Ethernet frame are padding.
    size_t end;
    /// How many bytes at the end of the frame on the wire the snapshot length of the capture cut.
    size_t num_bytes_not_captured;

    /// Whether an IP header was dissected: the headers inside an IP packet are dissected leniently
    /// (see `dissectLayer`).
    bool is_inside_ip = false;
    /// Set by the outermost IP header for the header that directly follows it: the port, TCP and
    /// payload columns describe only such a TCP or UDP header.
    bool next_is_directly_inside_outermost_ip = false;
    /// Set by a radiotap header for the 802.11 header after it: whether it is padded to four bytes.
    bool dot11_header_is_padded = false;
    /// `IP` or `IPv6` when the frame of a raw IP link type has only a part of the IP header.
    std::string_view link_type_of_cut_ip_packet;

    [[nodiscard]] size_t remaining() const { return end - pos; }
    [[nodiscard]] UInt32 byte(size_t offset) const { return static_cast<unsigned char>(data[pos + offset]); }
    [[nodiscard]] UInt16 bigEndian16(size_t offset) const { return unalignedLoadBigEndian<UInt16>(data + pos + offset); }
    [[nodiscard]] UInt32 bigEndian32(size_t offset) const { return unalignedLoadBigEndian<UInt32>(data + pos + offset); }
    [[nodiscard]] UInt16 littleEndian16(size_t offset) const { return unalignedLoadLittleEndian<UInt16>(data + pos + offset); }
    [[nodiscard]] UInt32 littleEndian32(size_t offset) const { return unalignedLoadLittleEndian<UInt32>(data + pos + offset); }

    void push(Layer layer, std::string_view name, UInt16 ether_type = 0)
    {
        layers[result.num_protocols] = {layer, ether_type};
        result.protocols[result.num_protocols] = name;
        ++result.num_protocols;
    }

    /// Dissects the header at `pos`, which has at least one byte, and returns what follows it.
    ///
    /// A header that is not complete, because the snapshot length of the capture cut it or
    /// because it is not valid, is not listed. What is listed instead depends on the layer
    /// before it. The headers up to the IP header say what the frame is, so the rest of the frame
    /// is listed as `RAW`: an Ethernet frame with a part of an IP header is `ETHERNET_II`, `RAW`.
    /// The headers inside an IP packet are the last ones that the columns need, and a part of a
    /// TCP header is still the TCP packet that `ip_protocol` names, so nothing is listed for it:
    /// an IP packet with a part of a TCP header is `ETHERNET_II`, `IP`.
    Next dissectLayer(Next next, bool is_directly_inside_outermost_ip)
    {
        switch (next)
        {
            case Next::End: return Next::End;
            case Next::Raw: push(Layer::Raw, "RAW"); return Next::End;
            case Next::Ethernet: return dissectEthernet();
            case Next::LLC: return dissectLLC();
            case Next::STP: return dissectSTP();
            case Next::Dot1Q: return dissectDot1Q();
            case Next::MPLS: return dissectMPLS();
            case Next::LinuxCooked: return dissectLinuxCooked();
            case Next::Loopback: return dissectLoopback();
            case Next::PPI: return dissectPPI();
            case Next::Radiotap: return dissectRadiotap();
            case Next::Dot11: return dissectDot11();
            case Next::ARP: return dissectARP();
            case Next::PPPoE: return dissectPPPoE();
            case Next::EAPOL: return dissectEAPOL();
            case Next::IPv4: return dissectIPv4();
            case Next::IPv6: return dissectIPv6();
            case Next::AH: return dissectAH();
            case Next::ESP: return dissectESP();
            case Next::TCP: return dissectTCP(is_directly_inside_outermost_ip);
            case Next::UDP: return dissectUDP(is_directly_inside_outermost_ip);
            case Next::ICMP: return dissectICMP();
            case Next::ICMPv6: return dissectICMPv6();
        }
    }

    /// What a frame of a link type starts with. The frame of a link type that is not dissected
    /// is raw as a whole.
    [[nodiscard]] Next getNextOfLinkType(UInt32 link_type) const
    {
        switch (link_type)
        {
            case linktype_null: return Next::Loopback;
            case linktype_ethernet: return Next::Ethernet;
            case linktype_ieee802_11: return Next::Dot11;
            case linktype_linux_sll: return Next::LinuxCooked;
            case linktype_ieee802_11_radiotap: return Next::Radiotap;
            case linktype_ppi: return Next::PPI;
            case linktype_raw:
            case linktype_raw_legacy:
            case linktype_ipv4:
            case linktype_ipv6:
            {
                /// `LINKTYPE_RAW` carries either IP version, told apart by the version nibble,
                /// while `LINKTYPE_IPV4` and `LINKTYPE_IPV6` carry only one.
                if (remaining() == 0)
                    return Next::Raw;
                const UInt32 version = byte(0) >> 4;
                if (version == 4 && link_type != linktype_ipv6)
                    return Next::IPv4;
                if (version == 6 && link_type != linktype_ipv4)
                    return Next::IPv6;
                return Next::Raw;
            }
            default: return Next::Raw;
        }
    }

    /// What follows a header whose type field is an EtherType.
    static Next getNextOfEtherType(UInt16 ether_type)
    {
        switch (ether_type)
        {
            case ethertype_ipv4: return Next::IPv4;
            case ethertype_ipv6: return Next::IPv6;
            case ethertype_arp: return Next::ARP;
            case ethertype_vlan:
            case ethertype_qinq:
            case ethertype_old_qinq: return Next::Dot1Q;
            case ethertype_mpls:
            case ethertype_mpls_multicast: return Next::MPLS;
            case ethertype_pppoe_discovery:
            case ethertype_pppoe_session: return Next::PPPoE;
            case ethertype_eapol: return Next::EAPOL;
            default: return Next::Raw;
        }
    }

    /// What follows an IPv4 header, an IPv6 header with its extension headers, or an
    /// Authentication Header, according to the protocol number that the header names.
    static Next getNextOfIPProtocol(UInt8 protocol)
    {
        switch (protocol)
        {
            case ip_protocol_icmp: return Next::ICMP;
            case ip_protocol_ipv4: return Next::IPv4;
            case ip_protocol_tcp: return Next::TCP;
            case ip_protocol_udp: return Next::UDP;
            case ip_protocol_ipv6: return Next::IPv6;
            case ip_protocol_esp: return Next::ESP;
            case ip_protocol_ah: return Next::AH;
            case ip_protocol_icmpv6: return Next::ICMPv6;
            default: return Next::Raw;
        }
    }

    /// The data of an IEEE 802.3 frame: `length` bytes that start with an LLC header. The bytes
    /// past the length are the padding of a short frame or a trailer.
    Next startLLC(UInt16 length)
    {
        end = std::min(end, pos + length);
        return Next::LLC;
    }

    /// Ethernet: the destination and the source addresses, six bytes each, and the type, which
    /// is an EtherType in an Ethernet II frame and the length of the data in an IEEE 802.3 frame.
    Next dissectEthernet()
    {
        static constexpr size_t header_size = 14;
        if (remaining() < header_size)
            return Next::Raw;

        if (result.num_protocols == 0)
        {
            result.eth_dst = data + pos;
            result.eth_src = data + pos + 6;
        }

        const UInt16 type_or_length = bigEndian16(12);
        if (type_or_length <= max_ieee802_3_length)
        {
            push(Layer::Ethernet, "IEEE802_3");
            pos += header_size;
            return startLLC(type_or_length);
        }

        push(Layer::Ethernet, "ETHERNET_II", type_or_length);
        pos += header_size;
        return getNextOfEtherType(type_or_length);
    }

    /// LLC (IEEE 802.2): the destination and the source service access points and the control
    /// field. When both access points are 0xAA and the control field is 0x03 (unnumbered
    /// information), it is the first three bytes of a `SNAP` header: three bytes of an
    /// organization code and an EtherType follow.
    Next dissectLLC()
    {
        static constexpr size_t snap_header_size = 8;
        if (remaining() >= snap_header_size && byte(0) == 0xAA && byte(1) == 0xAA && byte(2) == 0x03)
        {
            /// The protocol identifier is in the namespace of the organization code. It is an
            /// EtherType only for the zero code (RFC 1042) and for the code of 802.1H bridge
            /// tunneling, 00-00-F8; the data of another organization is not dissected.
            const UInt32 organization_code = (byte(3) << 16) | (byte(4) << 8) | byte(5);
            static constexpr UInt32 organization_code_rfc1042 = 0x000000;
            static constexpr UInt32 organization_code_bridge_tunnel = 0x0000F8;
            if (organization_code != organization_code_rfc1042 && organization_code != organization_code_bridge_tunnel)
            {
                push(Layer::Other, "SNAP");
                pos += snap_header_size;
                return Next::Raw;
            }

            const UInt16 ether_type = bigEndian16(6);
            push(Layer::SNAP, "SNAP", ether_type);
            pos += snap_header_size;
            return getNextOfEtherType(ether_type);
        }

        /// The control field is one byte in the unnumbered format, which has the two low bits
        /// set, and two bytes in the other formats.
        static constexpr size_t unnumbered_header_size = 3;
        if (remaining() < unnumbered_header_size)
            return Next::Raw;
        const size_t header_size = (byte(2) & 0x03) == 0x03 ? unnumbered_header_size : unnumbered_header_size + 1;
        if (remaining() < header_size)
            return Next::Raw;

        /// The access point of the Spanning Tree Protocol.
        const bool is_stp = byte(0) == 0x42 && byte(1) == 0x42;
        push(Layer::Other, "LLC");
        pos += header_size;
        return is_stp ? Next::STP : Next::Raw;
    }

    /// A configuration BPDU of the Spanning Tree Protocol: 35 bytes, and nothing after it.
    Next dissectSTP()
    {
        static constexpr size_t bpdu_size = 35;
        if (remaining() < bpdu_size)
            return Next::Raw;
        push(Layer::Other, "STP");
        return Next::End;
    }

    /// An 802.1Q tag: the priority and the VLAN identifier, and the type of what follows, which
    /// is an EtherType or the length of the data of an IEEE 802.3 frame, as in the Ethernet header.
    Next dissectDot1Q()
    {
        static constexpr size_t tag_size = 4;
        if (remaining() < tag_size)
            return Next::Raw;

        /// The tag right after the link-layer header.
        if (result.num_protocols == 1)
            result.vlan_id = bigEndian16(0) & 0x0FFF;

        const UInt16 type_or_length = bigEndian16(2);
        push(Layer::Dot1Q, "DOT1Q", type_or_length);
        pos += tag_size;
        if (type_or_length <= max_ieee802_3_length)
            return startLLC(type_or_length);
        return getNextOfEtherType(type_or_length);
    }

    /// An MPLS label: four bytes. The label with the bottom-of-stack bit is the last one. It
    /// does not name what it carries: an IP packet is told by its version nibble.
    Next dissectMPLS()
    {
        static constexpr size_t label_size = 4;
        if (remaining() < label_size)
            return Next::Raw;

        const bool is_bottom_of_stack = (byte(2) & 0x01) != 0;
        push(Layer::Other, "MPLS");
        pos += label_size;
        if (!is_bottom_of_stack)
            return Next::MPLS;
        if (remaining() == 0)
            return Next::End;

        const UInt32 version = byte(0) >> 4;
        if (version == 4)
            return Next::IPv4;
        if (version == 6)
            return Next::IPv6;
        return Next::Raw;
    }

    /// Linux cooked capture (`LINKTYPE_LINUX_SLL`): the packet type, the type and the address of
    /// the device, and the protocol, an EtherType, at the end of the 16 bytes.
    Next dissectLinuxCooked()
    {
        static constexpr size_t header_size = 16;
        if (remaining() < header_size)
            return Next::Raw;

        const UInt16 protocol = bigEndian16(14);
        push(Layer::Other, "SLL", protocol);
        pos += header_size;
        return getNextOfEtherType(protocol);
    }

    /// BSD loopback (`LINKTYPE_NULL`): the address family of the packet, four bytes in the byte
    /// order of the capturing host. `AF_INET` is 2 everywhere, while `AF_INET6` is 24 on NetBSD
    /// and OpenBSD, 28 on FreeBSD and 30 on macOS.
    Next dissectLoopback()
    {
        static constexpr size_t header_size = 4;
        if (remaining() < header_size)
            return Next::Raw;

        /// An address family is a small number, so a large one is in the other byte order.
        UInt32 family = littleEndian32(0);
        if (family > 0xFFFF)
            family = std::byteswap(family);

        push(Layer::Other, "LOOPBACK");
        pos += header_size;
        if (family == 2)
            return Next::IPv4;
        if (family == 24 || family == 28 || family == 30)
            return Next::IPv6;
        return Next::Raw;
    }

    /// PPI (Per-Packet Information): a version, flags, the length of the whole header, which
    /// includes the fields after these eight bytes, and the link type of the frame that follows
    /// the header. The numbers are little-endian.
    Next dissectPPI()
    {
        static constexpr size_t fixed_header_size = 8;
        if (remaining() < fixed_header_size)
            return Next::Raw;
        const size_t header_size = littleEndian16(2);
        if (header_size < fixed_header_size || header_size > remaining())
            return Next::Raw;

        const UInt32 link_type = littleEndian32(4);
        push(Layer::Other, "PPI");
        pos += header_size;
        if (remaining() == 0)
            return Next::End;
        return getNextOfLinkType(link_type);
    }

    /// Radiotap: a version, a padding byte, the length of the whole header and the bit mask of
    /// the fields that follow, little-endian. An 802.11 frame follows the header.
    Next dissectRadiotap()
    {
        static constexpr size_t fixed_header_size = 8;
        if (remaining() < fixed_header_size)
            return Next::Raw;
        const size_t header_size = littleEndian16(2);
        if (header_size < fixed_header_size || header_size > remaining())
            return Next::Raw;

        const UInt32 flags = getRadiotapFlags(header_size);
        push(Layer::Other, "RADIOTAP");
        pos += header_size;

        static constexpr UInt32 flag_fcs_at_end = 0x10;
        static constexpr UInt32 flag_data_padding = 0x20;
        static constexpr UInt32 flag_bad_fcs = 0x40;

        if (flags & flag_fcs_at_end)
        {
            /// The frame check sequence, four bytes at the end of the frame on the wire, is not a
            /// part of any layer. The snapshot length of the capture can cut a part of it or all
            /// of it, so only the bytes of it that were captured are removed.
            static constexpr size_t fcs_size = 4;
            if (remaining() + num_bytes_not_captured < fcs_size)
                return Next::Raw;
            end -= fcs_size - std::min(fcs_size, num_bytes_not_captured);
        }

        /// A frame that failed the check is damaged, so it is not dissected, also when the capture
        /// does not include the frame check sequence.
        if (flags & flag_bad_fcs)
            return Next::Raw;

        dot11_header_is_padded = (flags & flag_data_padding) != 0;
        return Next::Dot11;
    }

    /// The `Flags` field of a radiotap header, or zero when the header does not have it. The bit
    /// 31 of a bit mask of the fields says that one more bit mask follows it. The fields follow
    /// the bit masks in the order of the bits, each aligned to its size from the start of the
    /// header. `Flags`, one byte, is the bit 1, so only `TSFT`, eight bytes, the bit 0, can be
    /// before it.
    [[nodiscard]] UInt32 getRadiotapFlags(size_t header_size) const
    {
        static constexpr size_t bit_mask_size = 4;
        size_t offset = 4;
        const UInt32 fields = littleEndian32(offset);
        while (true)
        {
            if (offset + bit_mask_size > header_size)
                return 0;
            const bool has_more_bit_masks = (littleEndian32(offset) & 0x80000000) != 0;
            offset += bit_mask_size;
            if (!has_more_bit_masks)
                break;
        }

        static constexpr UInt32 field_tsft = 0x01;
        static constexpr UInt32 field_flags = 0x02;
        if (!(fields & field_flags))
            return 0;
        if (fields & field_tsft)
        {
            static constexpr size_t tsft_size = 8;
            offset = (offset + tsft_size - 1) / tsft_size * tsft_size + tsft_size;
        }
        if (offset >= header_size)
            return 0;
        return byte(offset);
    }

    /// An 802.11 frame. The frame control field, two bytes, has the type and the subtype of the
    /// frame, which define its header, and the flags. Only the data frames carry packets: their
    /// header is followed by an LLC header, unless the frame is encrypted.
    Next dissectDot11()
    {
        const bool is_padded = std::exchange(dot11_header_is_padded, false);

        static constexpr size_t frame_control_size = 2;
        if (remaining() < frame_control_size)
            return Next::Raw;

        const UInt32 type = (byte(0) >> 2) & 0x03;
        const UInt32 subtype = byte(0) >> 4;
        const UInt32 flags = byte(1);
        static constexpr UInt32 flags_to_and_from_distribution_system = 0x03;
        static constexpr UInt32 flag_protected = 0x40;
        /// In a QoS data frame, the `+HTC` flag: the HT Control field, four bytes, follows the QoS
        /// Control field.
        static constexpr UInt32 flag_order = 0x80;

        /// The frame control field, the duration and the receiver address.
        static constexpr size_t short_header_size = 10;
        /// With the transmitter address.
        static constexpr size_t header_size_with_transmitter = 16;
        /// With the third address and the sequence control field.
        static constexpr size_t full_header_size = 24;

        std::string_view name = "DOT11";
        size_t header_size = short_header_size;
        bool is_data = false;
        /// The offset of the QoS Control field of a QoS data frame.
        std::optional<size_t> qos_control_offset;

        static constexpr UInt32 type_management = 0;
        static constexpr UInt32 type_control = 1;
        static constexpr UInt32 type_data = 2;

        if (type == type_management)
        {
            switch (subtype)
            {
                case 0: name = "DOT11_ASSOC_REQ"; break;
                case 1: name = "DOT11_ASSOC_RESP"; break;
                case 2: name = "DOT11_REASSOC_REQ"; break;
                case 3: name = "DOT11_REASSOC_RESP"; break;
                case 4: name = "DOT11_PROBE_REQ"; break;
                case 5: name = "DOT11_PROBE_RESP"; break;
                case 8: name = "DOT11_BEACON"; break;
                case 10: name = "DOT11_DISASSOC"; break;
                case 11: name = "DOT11_AUTH"; break;
                case 12: name = "DOT11_DEAUTH"; break;
                default: break;
            }
            if (name != "DOT11")
                header_size = full_header_size;
        }
        else if (type == type_control)
        {
            switch (subtype)
            {
                /// The block acknowledgement control and the starting sequence follow the addresses.
                case 8: name = "DOT11_BLOCK_ACK_REQ"; header_size = header_size_with_transmitter + 4; break;
                /// And the bitmap, eight bytes.
                case 9: name = "DOT11_BLOCK_ACK"; header_size = header_size_with_transmitter + 12; break;
                case 10: name = "DOT11_PS_POLL"; header_size = header_size_with_transmitter; break;
                case 11: name = "DOT11_RTS"; header_size = header_size_with_transmitter; break;
                case 13: name = "DOT11_ACK"; break;
                case 14: name = "DOT11_CF_END"; header_size = header_size_with_transmitter; break;
                case 15: name = "DOT11_END_CF_ACK"; header_size = header_size_with_transmitter; break;
                default: break;
            }
        }
        else if (type == type_data)
        {
            is_data = true;
            header_size = full_header_size;
            /// A frame between two access points has the fourth address.
            if ((flags & flags_to_and_from_distribution_system) == flags_to_and_from_distribution_system)
                header_size += 6;
            /// The subtypes with the bit 3 have the QoS control field.
            if (subtype & 0x08)
            {
                name = "DOT11_QOS_DATA";
                qos_control_offset = header_size;
                header_size += 2;
                if (flags & flag_order)
                    header_size += 4;
            }
            else
                name = "DOT11_DATA";
        }

        if (remaining() < header_size)
            return Next::Raw;

        /// The fragment number of a data frame, the low four bits of the sequence control field.
        /// The data of a fragment other than the first one continues the data of the fragments
        /// before it, so it has no LLC header and is not dissected: the fragments are not
        /// reassembled.
        static constexpr size_t sequence_control_offset = 22;
        const bool is_first_fragment = !is_data || (littleEndian16(sequence_control_offset) & 0x0F) == 0;

        /// The `A-MSDU Present` bit of the QoS Control field: the body is a sequence of
        /// subframes, each with its own header before the LLC header. They are not dissected.
        static constexpr UInt32 qos_control_amsdu_present = 0x80;
        const bool is_amsdu = qos_control_offset && (byte(*qos_control_offset) & qos_control_amsdu_present);

        push(Layer::Other, name);
        pos += header_size;
        if (!is_data)
            return Next::End;

        /// The data padding flag of the radiotap header: the 802.11 header is padded to a
        /// multiple of four bytes. A frame that was cut inside the padding has only a part of it.
        if (is_padded)
            pos += std::min(remaining(), (4 - header_size % 4) % 4);

        if (!is_first_fragment || is_amsdu || (flags & flag_protected))
            return Next::Raw;
        return Next::LLC;
    }

    /// ARP for IPv4 over Ethernet: 28 bytes. The bytes after it are the padding of the frame.
    Next dissectARP()
    {
        static constexpr size_t packet_size = 28;
        if (remaining() < packet_size)
            return Next::Raw;
        push(Layer::Other, "ARP");
        pos += packet_size;
        return Next::Raw;
    }

    /// PPPoE: a version and a type, a code, a session identifier and the length of the payload.
    /// The code of a session packet, which carries a PPP frame, is zero; the payload of the
    /// discovery packets is a list of tags, which is a part of the PPPoE layer.
    Next dissectPPPoE()
    {
        static constexpr size_t header_size = 6;
        if (remaining() < header_size)
            return Next::Raw;

        const bool is_session = byte(1) == 0;
        const size_t payload_size = bigEndian16(4);
        push(Layer::Other, "PPPOE");
        pos += header_size;
        end = std::min(end, pos + payload_size);
        return is_session ? Next::Raw : Next::End;
    }

    /// EAPOL (IEEE 802.1X): a version, a packet type and the length of the body, which is a part
    /// of the EAPOL layer.
    Next dissectEAPOL()
    {
        static constexpr size_t header_size = 4;
        if (remaining() < header_size)
            return Next::Raw;
        push(Layer::Other, "EAPOL");
        return Next::End;
    }

    /// An IP header that cannot be dissected. Inside an IP packet, in a tunnel, nothing is listed
    /// for it. Otherwise the rest of the frame is listed as raw, and when the version nibble
    /// agrees with what the header before it names, the IP columns are still filled from the
    /// bytes of the header that were captured, so that the packet is not mistaken for a non-IP
    /// one.
    Next skipIncompleteIPHeader(UInt8 version)
    {
        if (is_inside_ip)
            return Next::End;
        if ((byte(0) >> 4) != version)
            return Next::Raw;

        /// The link type of a raw IP capture names the outermost layer.
        if (result.num_protocols == 0)
            link_type_of_cut_ip_packet = version == 4 ? "IP" : "IPv6";

        const size_t size = remaining();
        auto captured_byte = [&](size_t offset) -> std::optional<UInt8>
        {
            if (offset < size)
                return static_cast<UInt8>(byte(offset));
            return {};
        };
        auto captured_address = [&](size_t offset, size_t address_size) -> const char *
        {
            return offset + address_size <= size ? data + pos + offset : nullptr;
        };

        result.ip_version = version;
        if (version == 4)
        {
            result.ip_ttl = captured_byte(8);
            result.ip_protocol = captured_byte(9);
            result.src_addr = captured_address(12, 4);
            result.dst_addr = captured_address(16, 4);
        }
        else
        {
            /// The extension headers were not captured, so the type of the first one is reported.
            result.ip_protocol = captured_byte(6);
            result.ip_ttl = captured_byte(7);
            result.src_addr = captured_address(8, 16);
            result.dst_addr = captured_address(24, 16);
        }
        return Next::Raw;
    }

    /// IPv4: 20 bytes and the options. The header length, in four-byte units, is the low nibble
    /// of the first byte. The options are not looked at.
    Next dissectIPv4()
    {
        static constexpr size_t min_header_size = 20;
        const size_t header_size = (byte(0) & 0x0F) * 4;
        if ((byte(0) >> 4) != 4 || remaining() < min_header_size || header_size < min_header_size || header_size > remaining())
            return skipIncompleteIPHeader(4);

        const bool is_outermost = !std::exchange(is_inside_ip, true);
        const size_t total_length = bigEndian16(2);
        /// The fragment offset is in the lower 13 bits.
        const bool is_non_first_fragment = (bigEndian16(6) & 0x1FFF) != 0;
        const UInt8 protocol = static_cast<UInt8>(byte(9));

        if (is_outermost)
        {
            result.ip_version = 4;
            result.ip_ttl = static_cast<UInt8>(byte(8));
            result.ip_protocol = protocol;
            result.src_addr = data + pos + 12;
            result.dst_addr = data + pos + 16;
        }

        push(Layer::Other, "IP");

        /// The bytes past the total length, such as the padding of a short Ethernet frame, are
        /// not a part of the packet. A total length that is less than the header, which includes
        /// zero, as written with TCP segmentation offload, does not bound anything.
        if (total_length >= header_size)
            end = std::min(end, pos + total_length);
        pos += header_size;

        /// Only the first fragment starts with the header of the protocol that it carries.
        if (is_non_first_fragment)
            return Next::Raw;

        next_is_directly_inside_outermost_ip = is_outermost;
        return getNextOfIPProtocol(protocol);
    }

    /// IPv6: 40 bytes and the extension headers, which are listed as layers by their IANA
    /// keywords right after `IPv6`.
    Next dissectIPv6()
    {
        static constexpr size_t fixed_header_size = 40;
        if ((byte(0) >> 4) != 6 || remaining() < fixed_header_size)
            return skipIncompleteIPHeader(6);

        const bool is_outermost = !std::exchange(is_inside_ip, true);
        const size_t packet_start = pos;
        size_t payload_length = bigEndian16(4);
        UInt8 next_header = static_cast<UInt8>(byte(6));

        if (is_outermost)
        {
            result.ip_version = 6;
            result.ip_ttl = static_cast<UInt8>(byte(7));
            result.src_addr = data + pos + 8;
            result.dst_addr = data + pos + 24;
        }

        push(Layer::Other, "IPv6");
        pos += fixed_header_size;

        /// Every extension header names the header after it. A header that the snapshot length
        /// cut is still listed, and it is the last one that is known: what it names was not
        /// captured.
        bool is_cut = false;
        bool is_non_first_fragment = false;
        while (isIPv6ExtensionHeader(next_header))
        {
            if (result.num_protocols < PCAPDissectedPacket::max_layers)
                push(Layer::Other, getPCAPIPProtocolName(next_header));

            /// Every extension header starts with the `next header` byte and a length byte.
            if (remaining() < 2)
            {
                is_cut = true;
                break;
            }

            size_t header_size = 0;
            if (next_header == ip_protocol_fragment)
                header_size = 8; /// Fixed size; the second byte is reserved.
            else if (next_header == ip_protocol_ah)
                header_size = (byte(1) + 2) * 4; /// In four-byte units, minus two.
            else
                header_size = (byte(1) + 1) * 8; /// In eight-byte units, not including the first eight bytes.

            if (remaining() < header_size)
            {
                is_cut = true;
                break;
            }

            /// The payload length of a jumbogram is zero in the fixed header: it is in an option
            /// of the Hop-by-Hop Options header (RFC 2675).
            if (next_header == ip_protocol_hop_by_hop && payload_length == 0)
                payload_length = getJumboPayloadLength(header_size);

            /// The fragment offset is in the upper 13 bits of the third and the fourth bytes.
            if (next_header == ip_protocol_fragment)
                is_non_first_fragment = (bigEndian16(2) >> 3) != 0;

            next_header = static_cast<UInt8>(byte(0));
            pos += header_size;

            /// The headers after the Fragment header are present only in the first fragment
            /// (RFC 8200, section 4.5): the rest of a non-first fragment is fragment data.
            if (is_non_first_fragment)
                break;
        }

        if (is_outermost)
            result.ip_protocol = next_header;

        if (is_cut)
            return Next::End;

        /// The payload length counts the extension headers. The bytes past it are not a part of
        /// the packet. A zero length does not bound anything. When the packet ends inside the
        /// extension headers, the header after them is not a part of it, so it is not dissected.
        const size_t packet_end = packet_start + fixed_header_size + payload_length;
        if (payload_length != 0)
        {
            if (packet_end < pos)
                return Next::End;
            end = std::min(end, packet_end);
        }

        if (is_non_first_fragment)
            return Next::Raw;

        next_is_directly_inside_outermost_ip = is_outermost;
        return getNextOfIPProtocol(next_header);
    }

    /// The value of the Jumbo Payload option of the Hop-by-Hop Options header of `header_size`
    /// bytes at `pos`, or zero when the header does not have a valid one.
    [[nodiscard]] size_t getJumboPayloadLength(size_t header_size) const
    {
        static constexpr UInt32 option_pad1 = 0x00;
        static constexpr UInt32 option_jumbo_payload = 0xC2;

        /// The options follow the `next header` byte and the length byte.
        size_t offset = 2;
        while (offset < header_size)
        {
            /// The only option without a length.
            if (byte(offset) == option_pad1)
            {
                ++offset;
                continue;
            }
            if (offset + 2 > header_size)
                return 0;
            const size_t option_size = byte(offset + 1);
            if (offset + 2 + option_size > header_size)
                return 0;
            if (byte(offset) == option_jumbo_payload)
                return option_size == 4 ? bigEndian32(offset + 2) : 0;
            offset += 2 + option_size;
        }
        return 0;
    }

    /// The Authentication Header of IPsec: the `next header` byte, the length in four-byte units
    /// minus two, and at least ten more bytes. Inside IPv6 it is listed as an extension header
    /// (see `dissectIPv6`).
    Next dissectAH()
    {
        static constexpr size_t min_header_size = 12;
        if (remaining() < min_header_size)
            return Next::End;
        const size_t header_size = (byte(1) + 2) * 4;
        if (header_size < min_header_size || header_size > remaining())
            return Next::End;

        const UInt8 next_header = static_cast<UInt8>(byte(0));
        push(Layer::Other, "IPSEC_AH");
        pos += header_size;
        return getNextOfIPProtocol(next_header);
    }

    /// The Encapsulating Security Payload of IPsec: the security parameters index and the
    /// sequence number, and the encrypted data.
    Next dissectESP()
    {
        static constexpr size_t header_size = 8;
        if (remaining() < header_size)
            return Next::End;
        push(Layer::Other, "IPSEC_ESP");
        pos += header_size;
        return Next::Raw;
    }

    /// TCP: 20 bytes and the options. The header length, in four-byte units, is the high nibble
    /// of the byte 12. The options are not looked at.
    Next dissectTCP(bool is_directly_inside_outermost_ip)
    {
        static constexpr size_t min_header_size = 20;
        if (remaining() < min_header_size)
            return Next::End;
        const size_t header_size = (byte(12) >> 4) * 4;
        if (header_size < min_header_size || header_size > remaining())
            return Next::End;

        if (is_directly_inside_outermost_ip)
        {
            result.has_ports = true;
            result.src_port = bigEndian16(0);
            result.dst_port = bigEndian16(2);
            result.has_tcp = true;
            result.tcp_seq = bigEndian32(4);
            result.tcp_ack = bigEndian32(8);
            result.tcp_flags = static_cast<UInt8>(byte(13));
            result.payload = std::string_view(data + pos + header_size, remaining() - header_size);
        }

        push(Layer::Other, "TCP");
        pos += header_size;
        return Next::Raw;
    }

    /// UDP: the ports, the length of the datagram with the header, and the checksum.
    Next dissectUDP(bool is_directly_inside_outermost_ip)
    {
        static constexpr size_t header_size = 8;
        if (remaining() < header_size)
            return Next::End;

        if (is_directly_inside_outermost_ip)
        {
            result.has_ports = true;
            result.src_port = bigEndian16(0);
            result.dst_port = bigEndian16(2);

            /// The bytes past the length of the datagram are not its payload (RFC 768). A length
            /// that is less than the header is not valid (or is zero, as in an IPv6 jumbogram),
            /// and does not bound anything.
            size_t payload_size = remaining() - header_size;
            const size_t length = bigEndian16(4);
            if (length >= header_size)
                payload_size = std::min(payload_size, length - header_size);
            result.payload = std::string_view(data + pos + header_size, payload_size);
        }

        push(Layer::Other, "UDP");
        pos += header_size;
        return Next::Raw;
    }

    /// ICMP: the type, the code, the checksum and four bytes that depend on the type. What
    /// follows them is listed as raw, for example the data of an echo request, except the
    /// timestamps and the address mask, which are parts of the messages that are named after them.
    Next dissectICMP()
    {
        size_t header_size = 8;
        const UInt32 type = byte(0);
        if (type == 13 || type == 14) /// Timestamp and Timestamp Reply: three timestamps.
            header_size += 12;
        else if (type == 17 || type == 18) /// Address Mask Request and Address Mask Reply.
            header_size += 4;

        if (remaining() < header_size)
            return Next::End;
        push(Layer::Other, "ICMP");
        pos += header_size;
        return Next::Raw;
    }

    /// ICMPv6: the type, the code, the checksum and four bytes that depend on the type. What
    /// follows them is listed as raw, for example the data of an echo request, except in the
    /// messages of Neighbor Discovery (RFC 4861) and of Multicast Listener Discovery (RFC 3810),
    /// which consist of fixed fields and of lists of options, addresses and records to their end.
    Next dissectICMPv6()
    {
        size_t header_size = 8;
        bool is_whole_message = true;
        switch (byte(0))
        {
            case 130: header_size += 16; break; /// Multicast Listener Query: the multicast address.
            case 133: break; /// Router Solicitation.
            case 134: header_size += 8; break; /// Router Advertisement: the reachable time and the retransmission timer.
            case 135: /// Neighbor Solicitation: the target address.
            case 136: header_size += 16; break; /// Neighbor Advertisement: the target address.
            case 137: header_size += 32; break; /// Redirect: the target and the destination addresses.
            case 143: break; /// Multicast Listener Report, version 2.
            default: is_whole_message = false; break;
        }

        if (remaining() < header_size)
            return Next::End;
        push(Layer::Other, "ICMPv6");
        if (is_whole_message)
            return Next::End;
        pos += header_size;
        return Next::Raw;
    }

    /// The protocol carried by the outermost Ethernet frame: the name of the layer after the
    /// Ethernet header, its 802.1Q tags and its `SNAP` header.
    void fillEthernetType()
    {
        if (layers[0].layer != Layer::Ethernet)
            return;

        /// The header whose type field names the layer `inner`.
        size_t carrier = 0;
        size_t inner = 1;
        while (inner < result.num_protocols && layers[inner].layer == Layer::Dot1Q)
        {
            carrier = inner;
            ++inner;
        }
        if (inner < result.num_protocols && layers[inner].layer == Layer::SNAP)
        {
            carrier = inner;
            ++inner;
        }

        if (inner < result.num_protocols)
            result.eth_type = result.protocols[inner];

        /// When the snapshot length cut the header of the carried protocol, or left none of it,
        /// the type field of the carrier still names it. A cut 802.1Q tag is not named: the
        /// protocol encapsulated by it is not known.
        if (inner == result.num_protocols || layers[inner].layer == Layer::Raw)
        {
            const std::string_view name = getEtherTypeName(layers[carrier].ether_type);
            if (!name.empty())
                result.eth_type = name;
        }
    }
};

}

PCAPDissectedPacket dissectPCAPPacket(UInt32 link_type, std::string_view frame, UInt32 original_length)
{
    return Dissector(frame, original_length).dissect(link_type);
}

std::string_view getPCAPIPProtocolName(UInt8 protocol)
{
    switch (protocol)
    {
        case 0: return "HOPOPT";
        case 1: return "ICMP";
        case 2: return "IGMP";
        case 4: return "IPv4";
        case 6: return "TCP";
        case 17: return "UDP";
        case 41: return "IPv6";
        case 43: return "IPv6-Route";
        case 44: return "IPv6-Frag";
        case 47: return "GRE";
        case 50: return "ESP";
        case 51: return "AH";
        case 58: return "ICMPv6";
        case 59: return "IPv6-NoNxt";
        case 60: return "IPv6-Opts";
        case 89: return "OSPF";
        case 103: return "PIM";
        case 112: return "VRRP";
        case 115: return "L2TP";
        case 132: return "SCTP";
        case 135: return "Mobility Header";
        case 136: return "UDPLite";
        case 137: return "MPLS-in-IP";
        case 139: return "HIP";
        case 140: return "Shim6";
        default: return std::string_view(decimal_names.texts[protocol].data(), decimal_names.sizes[protocol]);
    }
}

}
