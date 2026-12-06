-- Tags: no-fasttest
-- no-fasttest: the PCAP format requires libtins/libpcap, which are not built in fasttest (ENABLE_LIBRARIES=0).

-- The UDP payload ends at the UDP length, not at the end of the IP packet.
-- The IPv4 packet carries a UDP datagram of 12 bytes (`ping`) followed by 7 more bytes (`PADDING`).
SELECT payload_length, payload
FROM format(PCAP, unhex(concat(
    'd4c3b2a1020004000000000000000000ffff000001000000',
    '00f15365000000003500000035000000',
    '00112233445566778899aabb080045000027000040004011b6c2c0000201c000020214e914e9000c000070696e6750414444494e47'
)));

-- A UDP length below the header size is invalid and does not bound the payload.
SELECT payload_length, payload
FROM format(PCAP, unhex(concat(
    'd4c3b2a1020004000000000000000000ffff000001000000',
    '00f15365000000003500000035000000',
    '00112233445566778899aabb080045000027000040004011b6c2c0000201c000020214e914e90000000070696e6750414444494e47'
)));
