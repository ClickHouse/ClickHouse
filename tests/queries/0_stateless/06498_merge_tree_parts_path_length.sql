-- The checks of the path of a part of `mergeTreeParts` take time that grows with the length of the path, and a short
-- expression can make the path long, so a path of more than 4096 bytes is rejected before them. Within that length,
-- a `..` component is still found under a deeply nested percent-encoding. The parts have no marks to read, so
-- nothing is requested from the disk.

-- A path at the limit, and one over it.
SELECT count() FROM mergeTreeParts(
    structure('x UInt8'),
    parts(Wide(path = repeat('a', 4096), marks_count = 0, ranges = [], has_lightweight_delete = 0)),
    disk(type = web, endpoint = 'http://localhost:11111/test/mtp_path_length/'),
    table_settings(index_granularity_bytes = 10485760));

SELECT count() FROM mergeTreeParts(
    structure('x UInt8'),
    parts(Wide(path = repeat('a', 4097), marks_count = 0, ranges = [], has_lightweight_delete = 0)),
    disk(type = web, endpoint = 'http://localhost:11111/test/mtp_path_length/'),
    table_settings(index_granularity_bytes = 10485760)); -- { serverError BAD_ARGUMENTS }

-- `%2525...252e` is `.` after two thousand decodings, which is not a parent directory.
SELECT count() FROM mergeTreeParts(
    structure('x UInt8'),
    parts(Wide(path = concat('%', repeat('25', 2000), '2e/a/'), marks_count = 0, ranges = [], has_lightweight_delete = 0)),
    disk(type = web, endpoint = 'http://localhost:11111/test/mtp_path_length/'),
    table_settings(index_granularity_bytes = 10485760));

-- Two of them in a row are `..`.
SELECT count() FROM mergeTreeParts(
    structure('x UInt8'),
    parts(Wide(path = concat('%', repeat('25', 1000), '2e%', repeat('25', 1000), '2e/a/'), marks_count = 0, ranges = [], has_lightweight_delete = 0)),
    disk(type = web, endpoint = 'http://localhost:11111/test/mtp_path_length/'),
    table_settings(index_granularity_bytes = 10485760)); -- { serverError BAD_ARGUMENTS }

-- The checks of this path took seconds.
SELECT count() FROM mergeTreeParts(
    structure('x UInt8'),
    parts(Wide(path = concat('%', repeat('25', 45000), '2e'), marks_count = 0, ranges = [], has_lightweight_delete = 0)),
    disk(type = web, endpoint = 'http://localhost:11111/test/mtp_path_length/'),
    table_settings(index_granularity_bytes = 10485760)); -- { serverError BAD_ARGUMENTS }
