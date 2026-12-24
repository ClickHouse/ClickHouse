-- The `Prometheus` output format reorders the rows of a `histogram` metric and fills in a missing
-- `le="+Inf"` bucket or `count` row (PrometheusTextOutputFormat::fixupBucketLabels).
-- Required behaviour, from the exposition format that the format documentation of `Prometheus`
-- points at (https://prometheus.io/docs/instrumenting/exposition_formats/#histograms-and-summaries):
--   * the buckets of a histogram appear in increasing numerical order of their `le` label,
--   * `_sum` and `_count` follow the buckets,
--   * a histogram must have a bucket with `le="+Inf"` and its value is identical to `_count`.
--
-- Rows are grouped by `name`, and `ORDER BY i` pins the order in which the format sees them:
--   `lat_seconds`  buckets fed out of order with the `sum` and the `count` rows in between; both a
--                  `count` row and a `le="+Inf"` bucket are present, so nothing is filled in. The
--                  `count` row is repeated to check that a repeated row is converted and kept, not
--                  dropped; the two rows are identical, so the output does not depend on the order
--                  in which the unstable sort inside the format leaves them.
--   `size_bytes`   a `count` row but no `le="+Inf"` bucket: the bucket is filled in from `_count`.
--   `wait_seconds` buckets only, no `sum` and no `count`: nothing is filled in.
-- A filled-in row is appended after the sorted rows, as the `_count` of the example in the format
-- documentation is; the three rules above hold for that output as well, because `_count` is not a
-- bucket and all the rows of one metric stay in one group.
SELECT name, type, labels, value
FROM values(
    'i UInt8, name String, type String, labels Map(String, String), value UInt32',
    ( 1, 'lat_seconds',  'histogram', map('le', '2'),     50),
    ( 2, 'lat_seconds',  'histogram', map('sum', ''),    123),
    ( 3, 'lat_seconds',  'histogram', map('count', ''),   60),
    ( 4, 'lat_seconds',  'histogram', map('le', '+Inf'),  60),
    ( 5, 'lat_seconds',  'histogram', map('count', ''),   60),
    ( 6, 'lat_seconds',  'histogram', map('le', '0.5'),   10),
    ( 7, 'size_bytes',   'histogram', map('le', '1024'),   7),
    ( 8, 'size_bytes',   'histogram', map('count', ''),    9),
    ( 9, 'wait_seconds', 'histogram', map('le', '1'),      3),
    (10, 'wait_seconds', 'histogram', map('le', '2'),      4)
)
ORDER BY i
FORMAT Prometheus;
