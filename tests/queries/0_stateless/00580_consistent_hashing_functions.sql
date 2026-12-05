-- Tags: no-fasttest

SELECT jumpConsistentHash(1, 1), jumpConsistentHash(42, 57), jumpConsistentHash(256, 1024), jumpConsistentHash(3735883980, 1), jumpConsistentHash(3735883980, 666), jumpConsistentHash(16045690984833335023, 255);
SELECT kostikConsistentHash(16045690984833335023, 1), kostikConsistentHash(16045690984833335023, 2), kostikConsistentHash(16045690984833335023, 3), kostikConsistentHash(16045690984833335023, 4), kostikConsistentHash(16045690984833335023, 173), kostikConsistentHash(16045690984833335023, 255);
SELECT jumpConsistentHash(intHash64(number), 787) FROM system.numbers LIMIT 1000000, 2;
SELECT kostikConsistentHash(16045690984833335023+number-number, 120) FROM system.numbers LIMIT 1000000, 2;

-- Values of kostikConsistentHash for many hashes, for each number of buckets and for each argument type.
SELECT n, groupBitXor(cityHash64(number, h)) FROM
(
    SELECT number, arrayJoin([
        (1, kostikConsistentHash(intHash64(number), 1)),
        (2, kostikConsistentHash(intHash64(number), 2)),
        (3, kostikConsistentHash(intHash64(number), 3)),
        (4, kostikConsistentHash(intHash64(number), 4)),
        (5, kostikConsistentHash(intHash64(number), 5)),
        (7, kostikConsistentHash(intHash64(number), 7)),
        (8, kostikConsistentHash(intHash64(number), 8)),
        (9, kostikConsistentHash(intHash64(number), 9)),
        (100, kostikConsistentHash(intHash64(number), 100)),
        (255, kostikConsistentHash(intHash64(number), 255)),
        (256, kostikConsistentHash(intHash64(number), 256)),
        (257, kostikConsistentHash(intHash64(number), 257)),
        (500, kostikConsistentHash(intHash64(number), 500)),
        (1000, kostikConsistentHash(intHash64(number), 1000)),
        (4095, kostikConsistentHash(intHash64(number), 4095)),
        (4096, kostikConsistentHash(intHash64(number), 4096)),
        (4097, kostikConsistentHash(intHash64(number), 4097)),
        (32767, kostikConsistentHash(intHash64(number), 32767)),
        (32768, kostikConsistentHash(intHash64(number), 32768))]) AS p, p.1 AS n, p.2 AS h
    FROM numbers(10000)
)
GROUP BY n ORDER BY n;

SELECT t, groupBitXor(cityHash64(number, h)) FROM
(
    SELECT number, arrayJoin([
        ('UInt8', kostikConsistentHash(CAST(intHash64(number) AS UInt8), 500)),
        ('UInt16', kostikConsistentHash(CAST(intHash64(number) AS UInt16), 500)),
        ('UInt32', kostikConsistentHash(CAST(intHash64(number) AS UInt32), 500)),
        ('UInt64', kostikConsistentHash(CAST(intHash64(number) AS UInt64), 500)),
        ('Int8', kostikConsistentHash(CAST(intHash64(number) AS Int8), 500)),
        ('Int16', kostikConsistentHash(CAST(intHash64(number) AS Int16), 500)),
        ('Int32', kostikConsistentHash(CAST(intHash64(number) AS Int32), 500)),
        ('Int64', kostikConsistentHash(CAST(intHash64(number) AS Int64), 500)),
        ('IPv4', kostikConsistentHash(toIPv4(toUInt32(intHash64(number) % 4294967296)), 500))]) AS p, p.1 AS t, p.2 AS h
    FROM numbers(10000)
)
GROUP BY t ORDER BY t;
