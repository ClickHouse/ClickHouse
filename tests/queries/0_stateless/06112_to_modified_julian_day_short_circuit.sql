-- `toModifiedJulianDay` throws on a value it cannot parse, so a condition in front of it must keep it away from such rows.
SET short_circuit_function_evaluation = 'enable';

SELECT sum(if(ds != 'x', toModifiedJulianDay(ds) > 0, 0)) FROM (SELECT if(number % 10 = 0, 'x', '2020-01-01') AS ds FROM numbers(100));
SELECT if(s != 'x', toModifiedJulianDay(s), NULL) FROM (SELECT arrayJoin(['x', '2020-01-01']) AS s);
SELECT multiIf(s = 'x', NULL, toModifiedJulianDay(s)) FROM (SELECT arrayJoin(['x', '2020-01-01']) AS s);
SELECT sum(s != 'x' AND toModifiedJulianDay(s) > 0) FROM (SELECT arrayJoin(['x', '2020-01-01']) AS s);
SELECT sum(s = 'x' OR toModifiedJulianDay(s) > 0) FROM (SELECT arrayJoin(['x', '2020-01-01']) AS s);
SELECT if(s != 'x', toModifiedJulianDay(s), NULL) FROM (SELECT arrayJoin([toFixedString('x', 10), toFixedString('2020-01-01', 10)]) AS s);

DROP TABLE IF EXISTS t_mjd_guard;
CREATE TABLE t_mjd_guard (s String, payload String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_mjd_guard VALUES ('2020-01-01', 'ok'), ('invalid', 'bad');

SELECT payload FROM t_mjd_guard WHERE s != 'invalid' AND toModifiedJulianDay(s) > 0
    SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, enable_multiple_prewhere_read_steps = 1;
SELECT payload FROM t_mjd_guard PREWHERE s != 'invalid' AND toModifiedJulianDay(s) > 0;

SELECT if(s != 'x', toModifiedJulianDay(s), NULL) FROM (SELECT arrayJoin(['x', '2020-01-01']) AS s)
    SETTINGS short_circuit_function_evaluation = 'disable'; -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }

DROP TABLE t_mjd_guard;
