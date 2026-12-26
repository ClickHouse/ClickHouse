-- groupUniqArray must keep the time zone of a DateTime argument

SELECT toTypeName(groupUniqArray(toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo')));
SELECT toTypeName(groupUniqArray(2)(toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo')));
SELECT groupUniqArray(toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo'));
SELECT groupUniqArray(2)(toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo'));
SELECT arraySort(groupUniqArray(toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo') + number % 3)) FROM numbers(10);
SELECT toTypeName(groupUniqArray(toDateTime('2020-01-01 00:00:00', 'UTC')));
SELECT toTypeName(finalizeAggregation(groupUniqArrayState(toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo'))));
SELECT toTypeName(groupUniqArray(toDate('2020-01-01')));
SELECT toTypeName(groupUniqArrayIf(toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo'), 1));
SELECT toTypeName(groupUniqArrayArray([toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo')]));
SELECT toTypeName(groupUniqArray(toNullable(toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo'))));
SELECT toTypeName(groupUniqArray(CAST(0, 'DateTime')));
