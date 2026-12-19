-- IPv4StringToNum* / IPv6StringToNum* with a NULL literal (Nullable(Nothing)) return NULL like a typed NULL.
-- https://github.com/ClickHouse/ClickHouse/issues/136182

SELECT IPv4StringToNumOrNull(NULL), toTypeName(IPv4StringToNumOrNull(NULL));
SELECT IPv4StringToNumOrNull(materialize(NULL)), toTypeName(IPv4StringToNumOrNull(materialize(NULL)));
SELECT IPv4StringToNum(NULL), toTypeName(IPv4StringToNum(NULL));
SELECT IPv4StringToNumOrDefault(materialize(NULL)), toTypeName(IPv4StringToNumOrDefault(materialize(NULL)));
SELECT IPv6StringToNumOrNull(NULL), toTypeName(IPv6StringToNumOrNull(NULL));
SELECT IPv6StringToNumOrNull(materialize(NULL)), toTypeName(IPv6StringToNumOrNull(materialize(NULL)));
SELECT IPv6StringToNum(materialize(NULL)), toTypeName(IPv6StringToNum(materialize(NULL)));
SELECT IPv6StringToNumOrDefault(NULL), toTypeName(IPv6StringToNumOrDefault(NULL));
SELECT INET_ATON(NULL), INET6_ATON(materialize(NULL));
SELECT x, IPv4StringToNumOrNull(x), IPv6StringToNum(x) FROM (SELECT arrayJoin([NULL, NULL]) AS x);
SELECT IPv4StringToNum(materialize(NULL)), IPv6StringToNum(NULL) SETTINGS cast_ipv4_ipv6_default_on_conversion_error = 1;
SELECT IPv4StringToNumOrNull(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
