-- quantile(s)TDigest(Weighted) return the DateTime maximum for values Float32 stores as 2^32 (#142423).
SELECT quantilesTDigest(0.5)(toDateTime(4294967295, 'UTC'));
SELECT quantilesTDigest(0.5)(toDateTime(arrayJoin([4294967295, 4294967295]), 'UTC'));
SELECT quantilesTDigest(0.75)(toDateTime(arrayJoin([0, 4294967295]), 'UTC'));
SELECT quantilesTDigestWeighted(0.5)(toDateTime(arrayJoin([4294967295, 4294967295]), 'UTC'), 10);
SELECT quantilesTDigest(1)(toDateTime(arrayJoin([0, 4294967295]), 'UTC'));
SELECT quantilesTDigest(0.5)(toDateTime(4294966295, 'UTC'));
SELECT quantileTDigest(toDateTime(4294967295, 'UTC'));
SELECT quantileTDigest(0.5)(toDateTime(arrayJoin([4294967295, 4294967295]), 'UTC'));
SELECT quantileTDigest(0.75)(toDateTime(arrayJoin([0, 4294967295]), 'UTC'));
SELECT quantileTDigestWeighted(0.5)(toDateTime(arrayJoin([4294967295, 4294967295]), 'UTC'), 10);
SELECT quantileTDigest(1)(toDateTime(arrayJoin([0, 4294967295]), 'UTC'));
SELECT quantileTDigest(toDateTime(4294967168, 'UTC')), quantileTDigest(toDateTime(4294967167, 'UTC'));
SELECT quantileTDigest(toDateTime(number + 4294967200, 'UTC')) FROM numbers(96);
