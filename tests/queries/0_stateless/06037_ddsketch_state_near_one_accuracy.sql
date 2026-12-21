-- A state written with a relative accuracy just below 1 must be readable back and mergeable

SELECT finalizeAggregation(unhex(hex(quantileDDState(0.9999999999999999)(1.0)))::AggregateFunction(quantileDD(0.9999999999999999), Float64)) > 0;

SELECT quantileDDMerge(0.9999999999999999)(s) > 0 FROM (
    SELECT quantileDDState(0.9999999999999999)(1.0) AS s
    UNION ALL
    SELECT unhex(hex(quantileDDState(0.9999999999999999)(2.0)))::AggregateFunction(quantileDD(0.9999999999999999), Float64));

SELECT quantileDDMerge(0.9999999999999999)(s) > 0 FROM (
    SELECT unhex(hex(quantileDDState(0.01)(1.0)))::AggregateFunction(quantileDD(0.9999999999999999), Float64) AS s
    UNION ALL
    SELECT unhex(hex(quantileDDState(0.9999999999999999)(2.0)))::AggregateFunction(quantileDD(0.9999999999999999), Float64));
