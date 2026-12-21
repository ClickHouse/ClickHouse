-- The versions of the classic pcap file header that the reader accepts, and the order of the two
-- length fields of a packet record that each accepted version implies.
-- Expected behaviour: the `FunctionDocumentation` of the `PCAP` format in
-- src/Processors/Formats/Impl/PCAPBlockInputFormat.cpp: `capture_length` is the number of bytes
-- saved in the file and `original_length` is the size of the packet on the wire, which is not
-- smaller than the saved part.

-- Every capture below carries the same 46-byte Ethernet frame with an IPv4/UDP `ping` datagram,
-- of a packet that was 64 bytes long on the wire. Only the version in the file header and the
-- order of the two lengths in the record header differ.

-- Version 543.0 was written by `tcpdump` of DG/UX. It is accepted, and its record header holds
-- the original length before the captured one, so 46 bytes are read and dissected.
SELECT number, capture_length, original_length, protocols, src_port, dst_port
FROM format(PCAP, unhex(concat(
    'd4c3b2a1', '1f02', '0000',                 -- the magic of microsecond timestamps, version 543.0
    '0000000000000000', 'ffff0000', '01000000', -- time zone and accuracy, snapshot length, Ethernet
    '0000000000000000', '40000000', '2e000000', -- timestamp, 64 bytes on the wire, 46 bytes saved
    '00112233445566778899aabb080045000020000040004011b6c9c0000201c000020230390050000c000070696e67'
)));

-- The two lengths were interchanged in version 2.3, but files of that version exist with either
-- order, so the larger of the two fields is the length on the wire. Both records below describe
-- the same packet: the first holds the original length first, the second the captured one.
SELECT number, capture_length, original_length, protocols, src_port, dst_port
FROM format(PCAP, unhex(concat(
    'd4c3b2a1', '0200', '0300',                 -- version 2.3
    '0000000000000000', 'ffff0000', '01000000',
    '0000000000000000', '40000000', '2e000000', -- 64 bytes on the wire, 46 bytes saved
    '00112233445566778899aabb080045000020000040004011b6c9c0000201c000020230390050000c000070696e67',
    '0000000000000000', '2e000000', '40000000', -- 46 bytes saved, 64 bytes on the wire
    '00112233445566778899aabb080045000020000040004011b6c9c0000201c000020230390050000c000070696e67'
)))
ORDER BY number;

-- Only the minor version 0 of the major version 543 is the DG/UX format: 543.1 is unknown.
SELECT count()
FROM format(PCAP, unhex(concat(
    'd4c3b2a1', '1f02', '0100',                 -- version 543.1
    '0000000000000000', 'ffff0000', '01000000',
    '0000000000000000', '40000000', '2e000000',
    '00112233445566778899aabb080045000020000040004011b6c9c0000201c000020230390050000c000070696e67'
))); -- { serverError UNKNOWN_FORMAT_VERSION }

-- The last version of the classic format is 2.4, so 2.5 is unknown as well.
SELECT count()
FROM format(PCAP, unhex(concat(
    'd4c3b2a1', '0200', '0500',                 -- version 2.5
    '0000000000000000', 'ffff0000', '01000000',
    '0000000000000000', '40000000', '2e000000',
    '00112233445566778899aabb080045000020000040004011b6c9c0000201c000020230390050000c000070696e67'
))); -- { serverError UNKNOWN_FORMAT_VERSION }
