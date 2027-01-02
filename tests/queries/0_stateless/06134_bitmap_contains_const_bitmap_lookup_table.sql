-- bitmapContains with a constant bitmap looks up containers in a table when the block is large compared to the bitmap.
-- Each query compares it with the per-row path (materialize) and returns the number of differences and of matches.

-- Bitset, array and run containers (run containers appear only after the state is serialized),
-- probed with values above the bitmap and above UInt32.
WITH (SELECT groupBitmapState(toUInt32(number)) FROM numbers(300000) WHERE number % 3 = 0) AS bm
SELECT sum(bitmapContains(bm, k) != bitmapContains(materialize(bm), k)), sum(bitmapContains(bm, k))
FROM (SELECT if(number % 10 = 0, 4294967296 + number, cityHash64(number) % 400000) AS k FROM numbers(100000)) SETTINGS max_block_size = 65536;

WITH (SELECT groupBitmapState(toUInt32(number)) FROM numbers(3000000) WHERE number % 100 = 0) AS bm
SELECT sum(bitmapContains(bm, k) != bitmapContains(materialize(bm), k)), sum(bitmapContains(bm, k))
FROM (SELECT toUInt32(cityHash64(number) % 3000000) AS k FROM numbers(100000)) SETTINGS max_block_size = 65536;

WITH (SELECT CAST(CAST(groupBitmapState(toUInt32(number)) AS String) AS AggregateFunction(groupBitmap, UInt32)) FROM numbers(300000)) AS bm
SELECT sum(bitmapContains(bm, k) != bitmapContains(materialize(bm), k)), sum(bitmapContains(bm, k))
FROM (SELECT toUInt32(cityHash64(number) % 400000) AS k FROM numbers(100000)) SETTINGS max_block_size = 65536;

-- Values far from zero, probed with values below and above them.
WITH (SELECT groupBitmapState(toUInt32(3000000000 + number)) FROM numbers(300000) WHERE number % 3 = 0) AS bm
SELECT sum(bitmapContains(bm, k) != bitmapContains(materialize(bm), k)), sum(bitmapContains(bm, k))
FROM (SELECT toUInt32(2999900000 + cityHash64(number) % 500000) AS k FROM numbers(100000)) SETTINGS max_block_size = 65536;

-- The first and the last container (keys 0 and 0xFFFF): values at both ends of UInt32, and negative values of signed types,
-- which are stored sign-extended and match their unsigned images.
WITH (SELECT groupBitmapState(toUInt32(if(number % 2 = 0, number, 4294901760 + number))) FROM numbers(20000)) AS bm
SELECT sum(bitmapContains(bm, k) != bitmapContains(materialize(bm), k)), sum(bitmapContains(bm, k))
FROM (SELECT toUInt32(if(number % 2 = 0, number % 30000, 4294901760 + number % 30000)) AS k FROM numbers(300000)) SETTINGS max_block_size = 300000;

WITH (SELECT groupBitmapState(toInt8(toInt64(number) - 128)) FROM numbers(256) WHERE number % 3 = 0) AS bm
SELECT sum(bitmapContains(bm, k) != bitmapContains(materialize(bm), k)), sum(bitmapContains(bm, k))
FROM (SELECT toUInt16(cityHash64(number) % 300) AS k FROM numbers(300000)) SETTINGS max_block_size = 300000;

WITH (SELECT groupBitmapState(toInt32(toInt64(number) - 150000)) FROM numbers(300000) WHERE number % 3 = 0) AS bm
SELECT sum(bitmapContains(bm, k) != bitmapContains(materialize(bm), k)), sum(bitmapContains(bm, k))
FROM (SELECT if(number % 2 = 0, toInt64(cityHash64(number) % 400000) - 200000, 4294967296 - toInt64(cityHash64(number) % 200000)) AS k FROM numbers(300000))
SETTINGS max_block_size = 300000;

-- A large bitmap without containers.
WITH (SELECT bitmapAnd(groupBitmapState(toUInt32(number)), groupBitmapState(toUInt32(number + 1000))) FROM numbers(100)) AS bm
SELECT sum(bitmapContains(bm, k) != bitmapContains(materialize(bm), k)), sum(bitmapContains(bm, k))
FROM (SELECT toUInt32(cityHash64(number) % 2000) AS k FROM numbers(100000)) SETTINGS max_block_size = 65536;
