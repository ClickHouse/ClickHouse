-- IPv4CIDRToRange with a non-constant IPv4 address and a constant CIDR, the
-- <ip not const, cidr const> specialization of FunctionIPv4CIDRToRange::executeTyped.
-- Expected results follow the FunctionDocumentation block of IPv4CIDRToRange in
-- src/Functions/FunctionsCodingIP.cpp: the tuple holds the first and the last
-- address of the subnet of the given prefix length.

SELECT IPv4CIDRToRange(materialize(toIPv4('192.168.5.2')), 16);
SELECT IPv4CIDRToRange(materialize(toIPv4('192.168.5.2')), 0);
SELECT IPv4CIDRToRange(materialize(toIPv4('192.168.5.2')), 24);
SELECT IPv4CIDRToRange(materialize(toIPv4('192.168.5.2')), 32);

-- The constant-CIDR specialization returns what the all-constant call returns.
SELECT IPv4CIDRToRange(materialize(toIPv4('192.168.5.2')), 16) = IPv4CIDRToRange(toIPv4('192.168.5.2'), 16);

-- Several rows and one constant CIDR: every row gets the range of its own /20 subnet.
SELECT ip, IPv4CIDRToRange(ip, 20)
FROM (SELECT toIPv4(concat('10.0.', toString(16 * number), '.7')) AS ip FROM numbers(4))
ORDER BY ip;
