-- A function of the day computed from a `toDate32` key of a projection is checked on the zero moment. In a time zone west
-- of UTC its day is 1969-12-31, out of the range of `Date`, and with `date_time_overflow_behavior = 'throw'` the check
-- must reject the projection instead of failing the query.

DROP TABLE IF EXISTS day_probe;

CREATE TABLE day_probe
(
    t DateTime('America/New_York'),
    PROJECTION p (SELECT toDate32(t), count() GROUP BY toDate32(t))
)
ENGINE = MergeTree ORDER BY t;

INSERT INTO day_probe VALUES ('2024-03-01 12:00:00');

SELECT toDate(t), count() FROM day_probe GROUP BY toDate(t)
SETTINGS date_time_overflow_behavior = 'throw', optimize_use_projections = 1;

SELECT toDate(t), count() FROM day_probe GROUP BY toDate(t)
SETTINGS date_time_overflow_behavior = 'saturate', optimize_use_projections = 1;

-- The zero moment itself: `toDate` of it is 1970-01-01 and does not throw.
INSERT INTO day_probe VALUES (0);

SELECT toDate(t), count() FROM day_probe GROUP BY toDate(t) ORDER BY 1
SETTINGS date_time_overflow_behavior = 'throw', optimize_use_projections = 1;

DROP TABLE day_probe;
