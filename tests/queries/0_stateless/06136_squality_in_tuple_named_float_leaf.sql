SET in_null_as_unknown = 1;

SELECT
    CAST([tuple(toFloat64('nan'))] AS Array(Tuple(x Float64)))
        IN CAST([tuple(toFloat64('nan'))] AS Array(Tuple(y Float64))),
    CAST([tuple(toFloat64('nan'))] AS Array(Tuple(x Float64)))
        IN materialize(CAST([tuple(toFloat64('nan'))] AS Array(Tuple(y Float64))));

SELECT count() FROM
    (SELECT
        CAST([tuple(toFloat64('nan'))] AS Array(Tuple(x Float64))) AS a,
        CAST([tuple(toFloat64('nan'))] AS Array(Tuple(y Float64))) AS b)
WHERE a IN b;

SELECT count() FROM
    (SELECT
        CAST([tuple(toFloat64('nan'))] AS Array(Tuple(x Float64))) AS a,
        CAST([tuple(toFloat64('nan'))] AS Array(Tuple(y Float64))) AS b)
WHERE a IN materialize(b);

DROP TABLE IF EXISTS squality_named_float_constraint;
CREATE TABLE squality_named_float_constraint
(
    a Array(Tuple(x Float64)),
    b Array(Tuple(y Float64)),
    CONSTRAINT c CHECK a IN (b, NULL)
) ENGINE = Memory;
INSERT INTO squality_named_float_constraint
SELECT
    CAST([tuple(toFloat64('nan'))] AS Array(Tuple(x Float64))),
    CAST([tuple(toFloat64('nan'))] AS Array(Tuple(y Float64))); -- { serverError VIOLATED_CONSTRAINT }
DROP TABLE squality_named_float_constraint;
