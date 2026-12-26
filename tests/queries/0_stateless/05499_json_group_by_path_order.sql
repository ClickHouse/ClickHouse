-- https://github.com/ClickHouse/ClickHouse/issues/120936
-- Only the first block loses a row. Equal nested objects must still form one group.
-- The totals row checks that both blocks use the same RowBinary encoding.
SELECT
    toString(data),
    count(),
    uniqExact(data),
    count(DISTINCT data),
    uniqExact(formatRow('RowBinary', data))
FROM
(
    WITH '{"images":[{"url":"a.jpg","width":100,"height":80,"alt":"cat","size":1200,"type":"jpg"}]}' AS img
    SELECT * FROM values('id UInt64, data JSON', (0, img), (1, img), (2, img))
    UNION ALL
    WITH '{"images":[{"url":"a.jpg","width":100,"height":80,"alt":"cat","size":1200,"type":"jpg"}]}' AS img
    SELECT * FROM values('id UInt64, data JSON', (3, img), (4, img), (5, img))
)
WHERE id != 0
GROUP BY data WITH TOTALS
SETTINGS max_threads = 1, max_block_size = 3;
