-- quantilesTDigest must range-check DateTime results like quantileTDigest: 4294967295 is stored as Float32 2^32.
SELECT quantilesTDigest(0.5)(toDateTime(4294967295, 'UTC')); -- { serverError DECIMAL_OVERFLOW }
SELECT quantilesTDigest(0.5)(toDateTime(arrayJoin([4294967295, 4294967295]), 'UTC')); -- { serverError DECIMAL_OVERFLOW }
SELECT quantilesTDigest(0.75)(toDateTime(arrayJoin([0, 4294967295]), 'UTC')); -- { serverError DECIMAL_OVERFLOW }
SELECT quantilesTDigestWeighted(0.5)(toDateTime(arrayJoin([4294967295, 4294967295]), 'UTC'), 10); -- { serverError DECIMAL_OVERFLOW }
SELECT quantilesTDigest(1)(toDateTime(arrayJoin([0, 4294967295]), 'UTC')); -- { serverError DECIMAL_OVERFLOW }
SELECT quantilesTDigest(0.5)(toDateTime(4294966295, 'UTC'));
