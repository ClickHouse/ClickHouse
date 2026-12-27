DROP TABLE IF EXISTS logsql_ip_range;
CREATE TABLE logsql_ip_range (id UInt8, ip Nullable(String)) ENGINE = Memory;
INSERT INTO logsql_ip_range VALUES (1, '10.1.2.3'), (2, '192.168.0.1'), (3, '2001:db8::1'), (4, 'invalid'), (5, ''), (6, NULL);

SET enable_logsql_dialect = 1;
SET logsql_table = 'logsql_ip_range';
SET dialect = 'logsql';

-- A value that cannot be parsed as an IP address matches the negated filter.
!ip:ipv4_range("10.0.0.0/8") | fields id | sort by (id);
!ip:ipv6_range("2001:db8::/32") | fields id | sort by (id);

-- Invalid input must not be treated as the zero address.
ip:ipv4_range("0.0.0.0") or ip:ipv6_range("::") | count();

-- Single addresses, explicit bounds and negation of a compound filter.
!(ip:ipv4_range("10.1.2.3") or ip:ipv6_range("2001:db8::1")) | fields id | sort by (id);
* | stats count() if (!ip:ipv4_range("10.0.0.0", "10.255.255.255")) as v4, count() if (!ip:ipv6_range("2001:db8::", "2001:db8::2")) as v6;

SET dialect = 'clickhouse';
DROP TABLE logsql_ip_range;
