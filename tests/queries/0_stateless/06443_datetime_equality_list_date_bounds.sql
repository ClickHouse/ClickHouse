-- Intersecting an OR of Date or Date32 comparisons must produce valid DateTime tuple elements.
DROP TABLE IF EXISTS t_in_list_dt;
CREATE TABLE t_in_list_dt (x DateTime) ENGINE = Memory;
INSERT INTO t_in_list_dt VALUES ('2024-01-01 00:00:00'), ('2024-01-02 00:00:00'), ('2024-01-03 00:00:00');

SET optimize_redundant_comparisons = 1, optimize_min_equality_disjunction_chain_length = 4;
SELECT count() FROM t_in_list_dt
WHERE (x = toDate('2024-01-01') OR x = toDate('2024-01-02') OR x = toDate('2024-01-03'))
    AND x != '2024-01-03 00:00:00';
SELECT count() FROM t_in_list_dt
WHERE (x = toDate32('2024-01-01') OR x = toDate32('2024-01-02') OR x = toDate32('2024-01-03'))
    AND x IN ('2024-01-02 00:00:00', '2024-01-03 00:00:00', '2024-01-04 00:00:00');
SELECT count() FROM t_in_list_dt
WHERE (x = toDate32('1969-12-31') OR x = toDate32('2024-01-02') OR x = toDate32('2024-01-03'))
    AND x != '2024-01-03 00:00:00';

DROP TABLE t_in_list_dt;

-- Midnight in Tokyo is not midnight UTC. Converting the list must not change which rows match.
SET session_timezone = 'Asia/Tokyo';
CREATE TABLE t_in_list_utc (x DateTime('UTC')) ENGINE = Memory;
INSERT INTO t_in_list_utc VALUES ('2024-01-01 00:00:00'), ('2024-01-02 00:00:00');
SELECT count() FROM t_in_list_utc
WHERE (x = toDate32('2024-01-01') OR x = toDate32('2024-01-02') OR x = toDate32('2024-01-03'))
    AND x != '2024-01-03 00:00:00';
DROP TABLE t_in_list_utc;
