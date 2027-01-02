-- widthBucket: finite opposite-sign Float64 bounds whose span exceeds DBL_MAX must not overflow to Inf.
SELECT x, widthBucket(x, -1e308, 1e308, 4), widthBucket(x / 1e300, -1e8, 1e8, 4)
FROM (SELECT arrayJoin([-9e307, -1e307, 0., 6e307]) AS x)
ORDER BY x;
SELECT widthBucket(0., -1e308, 1e308, 10), widthBucket(9e307, -1e308, 1e308, 4);
SELECT widthBucket(0., -1.7976931348623157e308, 1.7976931348623157e308, 10),
       widthBucket(-1.7976931348623157e308, -1.7976931348623157e308, 1.7976931348623157e308, 4),
       widthBucket(0., -1.5e308, 0.5e308, 4),
       widthBucket(-0.5e308, -1.5e308, 0.5e308, 4),
       widthBucket(-1.0e308, -1.5e308, 0.5e308, 4);
