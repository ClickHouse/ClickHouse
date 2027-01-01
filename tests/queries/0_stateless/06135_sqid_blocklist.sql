-- IDs that would contain a blocked word are regenerated with another prefix.
SELECT arrayJoin([15583, 21606, 44266, 79296, 97041, 125256]) AS n, sqidEncode(n) AS id, sqidDecode(id);

-- Checksums of many IDs pin the output of the blocklist rules.
SELECT sum(cityHash64(sqidEncode(number))) FROM numbers(300000);
SELECT sum(cityHash64(sqidEncode(number, number * 7919))) FROM numbers(100000);
SELECT sum(cityHash64(sqidEncode(number % 1000, intDiv(number, 1000), number * 104729))) FROM numbers(100000);
SELECT sum(cityHash64(sqidEncode(cityHash64(number)))) FROM numbers(100000);
SELECT countIf(sqidDecode(sqidEncode(number, number * 7919)) != [number, number * 7919]) FROM numbers(100000);
