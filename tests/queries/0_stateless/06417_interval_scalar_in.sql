SELECT toIntervalDay(1) IN (materialize(1.5)), toIntervalDay(1) NOT IN (materialize(1.5));
SELECT toIntervalDay(1) IN (materialize(1.0)), toIntervalDay(-1) IN (materialize(toUInt64('18446744073709551615')));
SELECT toIntervalDay(1) IN (materialize(toNullable(1.5))), nullIn(toIntervalDay(1), materialize(1.5));
SELECT toIntervalDay(1) IN (materialize('1'));
SELECT count() FROM numbers(5) WHERE toIntervalSecond(number) IN (number * 1.5);
