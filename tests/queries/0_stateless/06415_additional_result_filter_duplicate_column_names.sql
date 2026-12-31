-- `additional_result_filter` must work when the result has several columns with the same name.

SELECT number, number FROM numbers(2) SETTINGS additional_result_filter = '1';

SELECT number, number FROM numbers(3) SETTINGS additional_result_filter = 'number > 0';

SELECT number, number + 1 AS x, number FROM numbers(3) SETTINGS additional_result_filter = 'x = 2';

SELECT number, number FROM numbers(2) UNION ALL SELECT number, number FROM numbers(2) SETTINGS additional_result_filter = 'number = 1';
