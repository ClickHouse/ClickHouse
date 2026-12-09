-- The radiotap FCS flag describes the frame on the wire: only the captured bytes of the frame
-- check sequence are removed when the snapshot length cuts the frame.
-- The frames are: the FCS is not captured, two bytes of it are captured, all of it is captured.
SELECT number, capture_length, original_length, protocols, src_port, dst_port, payload_length, payload
FROM format(PCAP, unhex(concat(
    'd4c3b2a1020004000000000000000000ffff00007f000000',
    '00f15365000000004d00000051000000',
    '000009000200000010',
    '0802000000112233445566778899aabbccddeeff00111000',
    'aaaa030000000800',
    '45000024000040004011b6c5c0000201c0000202',
    '3039005000100000',
    '6162636465666768',
    '00f15365000000004f00000051000000',
    '000009000200000010',
    '0802000000112233445566778899aabbccddeeff00111000',
    'aaaa030000000800',
    '45000024000040004011b6c5c0000201c0000202',
    '3039005000100000',
    '6162636465666768',
    'dead',
    '00f15365000000005100000051000000',
    '000009000200000010',
    '0802000000112233445566778899aabbccddeeff00111000',
    'aaaa030000000800',
    '45000024000040004011b6c5c0000201c0000202',
    '3039005000100000',
    '6162636465666768',
    'deadbeef'
))) ORDER BY number FORMAT TSV;

-- The data of a non-first 802.11 fragment has no LLC header, so it is not dissected,
-- while the first fragment is.
SELECT number, protocols, ip_version, ip_protocol, src_port, dst_port, payload_length, payload
FROM format(PCAP, unhex(concat(
    'd4c3b2a1020004000000000000000000ffff000069000000',
    '00f15365000000004400000044000000',
    '0806000000112233445566778899aabbccddeeff00111000',
    'aaaa030000000800',
    '45000024000040004011b6c5c0000201c0000202',
    '30390050001000006162636465666768',
    '00f15365000000004400000044000000',
    '0806000000112233445566778899aabbccddeeff00111100',
    'aaaa030000000800',
    '45000024000040004011b6c5c0000201c0000202',
    '30390050001000006162636465666768'
))) ORDER BY number FORMAT TSV;
