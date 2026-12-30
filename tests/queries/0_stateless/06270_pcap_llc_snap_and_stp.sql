-- An IEEE 802.3 frame carries an `LLC` header, followed by a `SNAP` header when both service
-- access points are 0xAA and the control field is 0x03; the protocol named in the `SNAP` header
-- is dissected further, and `eth_type` is `LLC` or that protocol
-- (docs/reference/formats/PCAP.mdx, the `Layers` table and the `eth_type` row).
-- These frames take the other side of each of those conditions: a service access point that is
-- not 0xAA, a control field that is not 0x03, the 802.1H bridge tunneling organization code
-- 00-00-F8 instead of the zero code of RFC 1042, and an LLC header that only looks like the one
-- of the Spanning Tree Protocol, whose two access points are both 0x42.
SELECT number, eth_type, protocols, src_port, dst_port, payload
FROM format(PCAP, unhex(concat(
    'd4c3b2a1020004000000000000000000ffff000001000000',
    -- The source access point is not 0xAA, so this is an LLC header of three bytes and not
    -- the start of a `SNAP` header, and what follows it is not dissected.
    '00f15365000000001600000016000000',
    '0180c20000000011223344550008',
    'aa0003',
    '0000000800',
    -- Both access points are 0xAA, but the control field is not 0x03: again no `SNAP` header.
    -- The control field is two bytes in a format that is not unnumbered, so the LLC header
    -- is four bytes.
    '00f15365000000001600000016000000',
    '0180c20000000011223344550008',
    'aaaa00',
    '0000000800',
    -- A `SNAP` header of the 802.1H bridge tunneling organization code: its protocol
    -- identifier is an EtherType, so the IPv4 packet behind it is dissected.
    '00f15365000000003a0000003a000000',
    '0180c2000000001122334455002c',
    'aaaa030000f80800',
    '45000024000040004011b6c5c0000201c0000202',
    '3039005000100000',
    '6162636465666768',
    -- The destination access point is 0x42 but the source one is not, so this is an ordinary
    -- LLC frame and not a BPDU of the Spanning Tree Protocol. The 35 bytes behind the header are
    -- exactly as long as a configuration BPDU, so a dissector that ignored the source access point
    -- would report an `STP` layer here instead of the `RAW` layer that the test asserts.
    '00f15365000000003400000034000000',
    '0180c20000000011223344550026',
    '420003',
    '6162636465666768696a6b6c6d6e6f707172737475767778797a303132333435363738',
    -- The source access point is 0x42 but the destination one is not: the same 35 bytes are again
    -- a `RAW` layer and not a BPDU.
    '00f15365000000003400000034000000',
    '0180c20000000011223344550026',
    '004203',
    '6162636465666768696a6b6c6d6e6f707172737475767778797a303132333435363738',
    -- Both access points are 0x42: a configuration BPDU of the Spanning Tree Protocol follows.
    '00f15365000000003400000034000000',
    '0180c20000000011223344550026',
    '424203',
    '0000000000',
    '800000112233445500000000800000112233445580010000140002000f00'
))) ORDER BY number FORMAT TSV;

-- A frame whose data is shorter than its LLC header: two bytes, which is less than the three
-- bytes of an unnumbered header, and three bytes while the control field announces the four
-- byte format. Neither frame is dissected past the IEEE 802.3 header.
SELECT number, link_type, protocols
FROM format(PCAP, unhex(concat(
    'd4c3b2a1020004000000000000000000ffff000001000000',
    '00f15365000000001000000010000000',
    '0180c20000000011223344550002',
    'aaaa',
    '00f15365000000001100000011000000',
    '0180c20000000011223344550003',
    'aaaa00'
))) ORDER BY number FORMAT TSV;
