SET session_timezone = 'Asia/Tokyo';

SELECT
    toFloat64(toDateTime64(toDate('1970-01-01'), 0)) AS from_date,
    toFloat64(toDateTime64(toDate32('1970-01-01'), 0)) AS from_date32,
    toDateTime64(toDate('1970-01-01'), 3) AS dir_cast,
    CAST(toDate('1970-01-01'), 'DateTime64(3)') AS cast_direct;
