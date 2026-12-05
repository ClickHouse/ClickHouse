-- A state written with a relative accuracy just below 1 must be readable back

SELECT finalizeAggregation(unhex(hex(quantileDDState(0.9999999999999999)(1.)))::AggregateFunction(quantileDD(0.9999999999999999), Float64)) > 0;
