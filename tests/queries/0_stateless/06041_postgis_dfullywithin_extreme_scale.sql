-- The part of a segment that is near a point was found from a discriminant that multiplies four coordinate differences:
-- for the differences of 1e100 it overflowed to infinity and the disc around an end covered the whole segment, and for
-- the differences of 1e-100 it underflowed. The middle of these segments is half of their length away from both ends.

WITH 'MULTIPOINT(0 0,1e100 0)' AS a, 'LINESTRING(0 0,1e100 0)' AS b
SELECT dFullyWithinCartesian(a, b, 1e60), dFullyWithinCartesian(a, b, 4e99), dFullyWithinCartesian(a, b, 6e99),
    dWithinCartesian(a, 'POINT(5e99 0)', 1e60), distanceCartesian(a, 'POINT(5e99 0)');

WITH 'MULTIPOINT(0 0,1e-100 0)' AS a, 'LINESTRING(0 0,1e-100 0)' AS b
SELECT dFullyWithinCartesian(a, b, 1e-160), dFullyWithinCartesian(a, b, 4e-101), dFullyWithinCartesian(a, b, 6e-101);

-- The same for a slanted segment, and for a point that is off the line of the segment.
WITH 'MULTIPOINT(0 0,3e100 4e100)' AS a, 'LINESTRING(0 0,3e100 4e100)' AS b
SELECT dFullyWithinCartesian(a, b, 1e60), dFullyWithinCartesian(a, b, 2.4e100), dFullyWithinCartesian(a, b, 2.6e100);

SELECT dFullyWithinCartesian('POINT(5e99 1e99)', 'LINESTRING(0 0,1e100 0)', 5e99),
    dFullyWithinCartesian('POINT(5e99 1e99)', 'LINESTRING(0 0,1e100 0)', 5.2e99);
