SELECT IPv4RangeToCIDR(toIPv4('192.168.1.10'), toIPv4('192.168.1.20'));
SELECT IPv4RangeToCIDR(toIPv4('192.168.1.20'), toIPv4('192.168.1.10'));
SELECT IPv4RangeToCIDR(toIPv4('10.0.0.255'), toIPv4('10.0.1.0'));
SELECT IPv4RangeToCIDR(toUInt32(0), toUInt32(4294967295));
SELECT IPv4RangeToCIDR(toIPv4('255.255.255.255'), toUInt32(4294967295));

-- Round-trip every possible prefix length.
WITH toUInt8(number) AS bits,
     IPv4CIDRToRange(toIPv4('203.0.113.42'), bits) AS r
SELECT countIf(IPv4RangeToCIDR(r.1, r.2) != (r.1, bits)) FROM numbers(33);

SELECT IPv4RangeToCIDR(toUInt32(number), toIPv4('0.0.0.1')),
       IPv4RangeToCIDR(toIPv4('0.0.0.1'), toUInt32(number))
FROM numbers(3) ORDER BY number;

SELECT IPv4RangeToCIDR('bad', toIPv4('0.0.0.0')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
