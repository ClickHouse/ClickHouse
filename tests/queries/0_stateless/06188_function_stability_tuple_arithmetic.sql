-- The arithmetic of a point in time and a tuple of intervals depends on the time zone as the arithmetic of their
-- elements does, both through the operators and through the tuple functions of a `Dynamic`.
-- See `allow_time_zone_dependent_functions_in_keys`.

SET allow_time_zone_dependent_functions_in_keys = 0;

DROP TABLE IF EXISTS t_stability;

-- Adding calendar days to a date, or seconds to a point in time, does not use a time zone,
-- with the operator as well as with the function.
CREATE TABLE t_stability (d Date) ENGINE = MergeTree ORDER BY addTupleOfIntervals(d, tuple(INTERVAL 1 DAY));
DROP TABLE t_stability;
CREATE TABLE t_stability (d Date) ENGINE = MergeTree ORDER BY d + tuple(INTERVAL 1 DAY);
DROP TABLE t_stability;
CREATE TABLE t_stability (t DateTime) ENGINE = MergeTree ORDER BY t + tuple(INTERVAL 1 HOUR);
DROP TABLE t_stability;
CREATE TABLE t_stability (d Date) ENGINE = MergeTree ORDER BY d - tuple(INTERVAL 1 MONTH, INTERVAL 1 DAY);
DROP TABLE t_stability;

-- Adding days to a point in time does.
CREATE TABLE t_stability (t DateTime) ENGINE = MergeTree ORDER BY t + tuple(INTERVAL 1 DAY); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_stability (t DateTime) ENGINE = MergeTree ORDER BY t - tuple(INTERVAL 1 HOUR, INTERVAL 1 MONTH); -- { serverError BAD_ARGUMENTS }

-- A `Dynamic` can hold a tuple of points in time, which none of the scalar types describes.
CREATE TABLE t_stability (d Dynamic) ENGINE = MergeTree
ORDER BY toUInt32(dynamicElement(tuplePlus(d, tuple(INTERVAL 1 DAY)), 'Tuple(DateTime)').1)
SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_stability (a Dynamic, b Dynamic, c Dynamic) ENGINE = MergeTree
ORDER BY toUInt32(dynamicElement(tuplePlus(a, b, c), 'Tuple(DateTime)').1)
SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }

-- The arithmetic of numbers in a `Dynamic` is still allowed.
CREATE TABLE t_stability (d Dynamic) ENGINE = MergeTree
ORDER BY toUInt32(dynamicElement(d + 1, 'UInt64'))
SETTINGS allow_nullable_key = 1;
DROP TABLE t_stability;
