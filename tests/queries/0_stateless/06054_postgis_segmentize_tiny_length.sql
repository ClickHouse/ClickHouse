-- A length of a segment that needs more halvings of an edge than a number of pieces has bits: the number of the pieces
-- is compared with the limit after every doubling, so the query is rejected and the number does not overflow.

SELECT segmentizeSpherical('LINESTRING(0 0,0 1)', 1e-30); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT segmentizeSpherical('LINESTRING(0 0,0 1)', 1e-300); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT segmentizeSpherical('LINESTRING(0 0,0 1)', 2.2250738585072014e-308); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT segmentizeSpherical('LINESTRING(0 0,0 1)', 5e-324); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT segmentizeSpherical('POLYGON((0 0,0 1,1 1,0 0))', 5e-324); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT segmentizeSpherical('MULTILINESTRING((0 0,0 1e-9),(0 0,0 1))', 5e-324); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT segmentizeSpherical(CAST([(0, 0), (0, 1)] AS LineString), pow(10., -40. * number)) FROM numbers(1, 8); -- { serverError TOO_LARGE_ARRAY_SIZE }

-- An edge of about 0.1 nanometers is not longer than the length, and an edge of the length zero is not divided.
SELECT asText(segmentizeSpherical('LINESTRING(0 0,0 1e-15)', 1e-9)), asText(segmentizeSpherical('LINESTRING(0 0,0 0)', 5e-324));
-- The most halvings that fit the limit: 2^23 pieces.
SELECT numPoints(segmentizeSpherical(CAST([(0, 0), (0, 1)] AS LineString), 0.02));
SELECT numPoints(segmentizeSpherical(CAST([(0, 0), (0, 1)] AS LineString), 0.01)); -- { serverError TOO_LARGE_ARRAY_SIZE }

-- The same lengths for the other functions that make points along a line.
SELECT segmentizeCartesian('LINESTRING(0 0,12 0)', 5e-324), segmentizeCartesian('LINESTRING(0 0,12 0)', 1e-30);
SELECT segmentizeCartesian('LINESTRING(0 0,12 0)', 1e-7); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT lineInterpolatePointsCartesian('LINESTRING(0 0,12 0)', 5e-324); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT lineInterpolatePointsSpherical('LINESTRING(0 0,10 10,20 5)', 5e-324); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT lineInterpolatePointsSpheroid('LINESTRING(0 0,10 10,20 5)', 5e-324); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT squareGrid(5e-324, 'LINESTRING(0 0,1 1)'); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT hexagonGrid(5e-324, 'LINESTRING(0 0,1 1)'); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT hausdorffDistanceCartesian('LINESTRING(0 0,2 0)', 'LINESTRING(0 1,1 2,2 1)', 5e-324); -- { serverError BAD_ARGUMENTS }
SELECT frechetDistanceCartesian('LINESTRING(0 0,2 0)', 'LINESTRING(0 1,1 2,2 1)', 5e-324); -- { serverError BAD_ARGUMENTS }
