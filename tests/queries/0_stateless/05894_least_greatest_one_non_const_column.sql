-- `least` and `greatest` of one non-constant argument and constant ones: the first of equal best arguments wins.

SELECT least(toString(number), '3', '1'), greatest(toString(number), '3', '1'), least('2', toString(number)), greatest('2', toString(number), '2') FROM numbers(4);
SELECT greatest([0.], [-0.], [toFloat64(number) - 1]), least([-0.], [toFloat64(number)], [0.]) FROM numbers(3);
SELECT greatest([nan], [toFloat64(number)], [1.]), least([nan], [toFloat64(number)], [1.]) FROM numbers(3);
SELECT least(tuple(number % 3, 'x'), tuple(1, 'y'), tuple(1, 'x')), greatest(tuple(1, 'y'), tuple(number % 3, 'z')) FROM numbers(3);
SELECT least(if(number % 2 = 0, NULL, toString(number)), '1'), greatest(if(number % 2 = 0, NULL, toString(number)), '1') FROM numbers(4);
SELECT least(toLowCardinality(toString(number)), 'a', '2'), toTypeName(least(toLowCardinality(toString(number)), 'a')) FROM numbers(3);
SELECT sum(cityHash64(least(toString(number), 'b', 'a', 'c'))), sum(cityHash64(greatest(toString(number), 'b', '5', 'c'))) FROM numbers(10000);
