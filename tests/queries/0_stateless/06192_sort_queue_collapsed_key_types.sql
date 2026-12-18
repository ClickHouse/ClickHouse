SET enable_time_time64_type = 1;

DROP TABLE IF EXISTS t_sort_queue_types;
CREATE TABLE t_sort_queue_types (n UInt64, d32 Decimal32(3), d64 Nullable(Decimal64(5)), dt64 DateTime64(3, 'UTC'), t64 Nullable(Time64(3)), ip4 IPv4, ip6 Nullable(IPv6), u128 UInt128, i256 Nullable(Int256), bf16 BFloat16, d128 Decimal128(10), d256 Nullable(Decimal256(20))) ENGINE = MergeTree ORDER BY n SETTINGS index_granularity = 64;
INSERT INTO t_sort_queue_types SELECT number, toDecimal32(((number * 7919) % 20001 - 10000) / 100, 3), if(number % 13 = 0, NULL, toDecimal64(((number * 7919) % 20001 - 10000) / 1000, 5)), toDateTime64('2020-01-01 00:00:00', 3, 'UTC') + toIntervalMillisecond((number * 7919) % 100003 - 50000), if(number % 11 = 0, NULL, toTime64((number * 7919) % 86400 - 43200, 3)), toIPv4((number * 2654435761) % 4294967296), if(number % 17 = 0, NULL, toIPv6(IPv4NumToString(toUInt32((number * 2654435761) % 4294967296)))), bitShiftLeft(toUInt128(number * 7919 % 10007), 64) + number % 3, if(number % 19 = 0, NULL, toInt256((number * 7919) % 20001) - 10000), toBFloat16(((number * 7919) % 2001 - 1000) / 8), toDecimal128(((number * 7919) % 20001 - 10000) / 100, 10), if(number % 23 = 0, NULL, toDecimal256(((number * 7919) % 20001 - 10000) / 100, 20)) FROM numbers(2000);

SELECT 'd32 ASC', (SELECT cityHash64(groupArray(ifNull(toString(d32), 'NULL'))) FROM (SELECT d32 FROM t_sort_queue_types ORDER BY d32 ASC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(d32), 'NULL'))) FROM (SELECT d32 FROM t_sort_queue_types ORDER BY d32 ASC SETTINGS max_block_size = 100000));
SELECT 'd32 DESC', (SELECT cityHash64(groupArray(ifNull(toString(d32), 'NULL'))) FROM (SELECT d32 FROM t_sort_queue_types ORDER BY d32 DESC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(d32), 'NULL'))) FROM (SELECT d32 FROM t_sort_queue_types ORDER BY d32 DESC SETTINGS max_block_size = 100000));
SELECT 'd64 ASC', (SELECT cityHash64(groupArray(ifNull(toString(d64), 'NULL'))) FROM (SELECT d64 FROM t_sort_queue_types ORDER BY d64 ASC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(d64), 'NULL'))) FROM (SELECT d64 FROM t_sort_queue_types ORDER BY d64 ASC SETTINGS max_block_size = 100000));
SELECT 'd64 DESC', (SELECT cityHash64(groupArray(ifNull(toString(d64), 'NULL'))) FROM (SELECT d64 FROM t_sort_queue_types ORDER BY d64 DESC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(d64), 'NULL'))) FROM (SELECT d64 FROM t_sort_queue_types ORDER BY d64 DESC SETTINGS max_block_size = 100000));
SELECT 'dt64 ASC', (SELECT cityHash64(groupArray(ifNull(toString(dt64), 'NULL'))) FROM (SELECT dt64 FROM t_sort_queue_types ORDER BY dt64 ASC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(dt64), 'NULL'))) FROM (SELECT dt64 FROM t_sort_queue_types ORDER BY dt64 ASC SETTINGS max_block_size = 100000));
SELECT 'dt64 DESC', (SELECT cityHash64(groupArray(ifNull(toString(dt64), 'NULL'))) FROM (SELECT dt64 FROM t_sort_queue_types ORDER BY dt64 DESC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(dt64), 'NULL'))) FROM (SELECT dt64 FROM t_sort_queue_types ORDER BY dt64 DESC SETTINGS max_block_size = 100000));
SELECT 't64 ASC', (SELECT cityHash64(groupArray(ifNull(toString(t64), 'NULL'))) FROM (SELECT t64 FROM t_sort_queue_types ORDER BY t64 ASC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(t64), 'NULL'))) FROM (SELECT t64 FROM t_sort_queue_types ORDER BY t64 ASC SETTINGS max_block_size = 100000));
SELECT 't64 DESC', (SELECT cityHash64(groupArray(ifNull(toString(t64), 'NULL'))) FROM (SELECT t64 FROM t_sort_queue_types ORDER BY t64 DESC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(t64), 'NULL'))) FROM (SELECT t64 FROM t_sort_queue_types ORDER BY t64 DESC SETTINGS max_block_size = 100000));
SELECT 'ip4 ASC', (SELECT cityHash64(groupArray(ifNull(toString(ip4), 'NULL'))) FROM (SELECT ip4 FROM t_sort_queue_types ORDER BY ip4 ASC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(ip4), 'NULL'))) FROM (SELECT ip4 FROM t_sort_queue_types ORDER BY ip4 ASC SETTINGS max_block_size = 100000));
SELECT 'ip4 DESC', (SELECT cityHash64(groupArray(ifNull(toString(ip4), 'NULL'))) FROM (SELECT ip4 FROM t_sort_queue_types ORDER BY ip4 DESC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(ip4), 'NULL'))) FROM (SELECT ip4 FROM t_sort_queue_types ORDER BY ip4 DESC SETTINGS max_block_size = 100000));
SELECT 'ip6 ASC', (SELECT cityHash64(groupArray(ifNull(toString(ip6), 'NULL'))) FROM (SELECT ip6 FROM t_sort_queue_types ORDER BY ip6 ASC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(ip6), 'NULL'))) FROM (SELECT ip6 FROM t_sort_queue_types ORDER BY ip6 ASC SETTINGS max_block_size = 100000));
SELECT 'ip6 DESC', (SELECT cityHash64(groupArray(ifNull(toString(ip6), 'NULL'))) FROM (SELECT ip6 FROM t_sort_queue_types ORDER BY ip6 DESC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(ip6), 'NULL'))) FROM (SELECT ip6 FROM t_sort_queue_types ORDER BY ip6 DESC SETTINGS max_block_size = 100000));
SELECT 'u128 ASC', (SELECT cityHash64(groupArray(ifNull(toString(u128), 'NULL'))) FROM (SELECT u128 FROM t_sort_queue_types ORDER BY u128 ASC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(u128), 'NULL'))) FROM (SELECT u128 FROM t_sort_queue_types ORDER BY u128 ASC SETTINGS max_block_size = 100000));
SELECT 'u128 DESC', (SELECT cityHash64(groupArray(ifNull(toString(u128), 'NULL'))) FROM (SELECT u128 FROM t_sort_queue_types ORDER BY u128 DESC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(u128), 'NULL'))) FROM (SELECT u128 FROM t_sort_queue_types ORDER BY u128 DESC SETTINGS max_block_size = 100000));
SELECT 'i256 ASC', (SELECT cityHash64(groupArray(ifNull(toString(i256), 'NULL'))) FROM (SELECT i256 FROM t_sort_queue_types ORDER BY i256 ASC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(i256), 'NULL'))) FROM (SELECT i256 FROM t_sort_queue_types ORDER BY i256 ASC SETTINGS max_block_size = 100000));
SELECT 'i256 DESC', (SELECT cityHash64(groupArray(ifNull(toString(i256), 'NULL'))) FROM (SELECT i256 FROM t_sort_queue_types ORDER BY i256 DESC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(i256), 'NULL'))) FROM (SELECT i256 FROM t_sort_queue_types ORDER BY i256 DESC SETTINGS max_block_size = 100000));
SELECT 'bf16 ASC', (SELECT cityHash64(groupArray(ifNull(toString(bf16), 'NULL'))) FROM (SELECT bf16 FROM t_sort_queue_types ORDER BY bf16 ASC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(bf16), 'NULL'))) FROM (SELECT bf16 FROM t_sort_queue_types ORDER BY bf16 ASC SETTINGS max_block_size = 100000));
SELECT 'bf16 DESC', (SELECT cityHash64(groupArray(ifNull(toString(bf16), 'NULL'))) FROM (SELECT bf16 FROM t_sort_queue_types ORDER BY bf16 DESC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(bf16), 'NULL'))) FROM (SELECT bf16 FROM t_sort_queue_types ORDER BY bf16 DESC SETTINGS max_block_size = 100000));
SELECT 'd128 ASC', (SELECT cityHash64(groupArray(ifNull(toString(d128), 'NULL'))) FROM (SELECT d128 FROM t_sort_queue_types ORDER BY d128 ASC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(d128), 'NULL'))) FROM (SELECT d128 FROM t_sort_queue_types ORDER BY d128 ASC SETTINGS max_block_size = 100000));
SELECT 'd128 DESC', (SELECT cityHash64(groupArray(ifNull(toString(d128), 'NULL'))) FROM (SELECT d128 FROM t_sort_queue_types ORDER BY d128 DESC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(d128), 'NULL'))) FROM (SELECT d128 FROM t_sort_queue_types ORDER BY d128 DESC SETTINGS max_block_size = 100000));
SELECT 'd256 ASC', (SELECT cityHash64(groupArray(ifNull(toString(d256), 'NULL'))) FROM (SELECT d256 FROM t_sort_queue_types ORDER BY d256 ASC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(d256), 'NULL'))) FROM (SELECT d256 FROM t_sort_queue_types ORDER BY d256 ASC SETTINGS max_block_size = 100000));
SELECT 'd256 DESC', (SELECT cityHash64(groupArray(ifNull(toString(d256), 'NULL'))) FROM (SELECT d256 FROM t_sort_queue_types ORDER BY d256 DESC SETTINGS max_block_size = 32))
    = (SELECT cityHash64(groupArray(ifNull(toString(d256), 'NULL'))) FROM (SELECT d256 FROM t_sort_queue_types ORDER BY d256 DESC SETTINGS max_block_size = 100000));

DROP TABLE t_sort_queue_types;
