-- A NULL packet field read into a non-Nullable column with a `DEFAULT` expression, such as the destination port of an ICMP packet,
-- gets the value of the expression only with `input_format_defaults_for_omitted_fields`, otherwise the default of the type.
SELECT number, dst_port
FROM format(PCAP, 'number UInt64, dst_port UInt16 DEFAULT number + 100', unhex(concat(
    'd4c3b2a1020004000000000000000000ffff000001000000',
    '00000000000000002a0000002a000000',
    '00112233445566778899aabb08004500001c000040004001b6ddc0000201c00002020800f7ff00000000'
)))
SETTINGS input_format_null_as_default = 1, input_format_defaults_for_omitted_fields = 0;

SELECT number, dst_port
FROM format(PCAP, 'number UInt64, dst_port UInt16 DEFAULT number + 100', unhex(concat(
    'd4c3b2a1020004000000000000000000ffff000001000000',
    '00000000000000002a0000002a000000',
    '00112233445566778899aabb08004500001c000040004001b6ddc0000201c00002020800f7ff00000000'
)))
SETTINGS input_format_null_as_default = 1, input_format_defaults_for_omitted_fields = 1;
