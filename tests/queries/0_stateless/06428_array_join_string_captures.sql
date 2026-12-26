CREATE TEMPORARY TABLE aj_timezones (items Array(UInt8), tz String);
INSERT INTO aj_timezones VALUES ([0,0,0,0], 'Invalid/Timezone'), ([1,1,1,1], 'UTC');

SELECT DISTINCT item, if(item = 0, 'skipped', formatDateTime(toDateTime(0), '%F', tz))
FROM aj_timezones ARRAY JOIN items AS item ORDER BY item
SETTINGS query_plan_lift_up_array_join = 0, query_plan_filter_push_down = 0,
    enable_lazy_columns_replication = 1, short_circuit_function_evaluation = 'force_enable';

CREATE TEMPORARY TABLE aj_strings (items Array(UInt64), s String);
INSERT INTO aj_strings SELECT range(8000), repeat('a', 64000);

SELECT sum(length(arrayMap(v -> substring(s, v + 1, 1), [0, 1])))
FROM aj_strings ARRAY JOIN items AS item
SETTINGS max_memory_usage = '100Mi';

-- A selected invalid value must still throw.
SELECT if(item = 0, formatDateTime(toDateTime(0), '%F', tz), 'skipped')
FROM aj_timezones ARRAY JOIN items AS item
SETTINGS enable_lazy_columns_replication = 1, short_circuit_function_evaluation = 'force_enable'; -- { serverError BAD_ARGUMENTS }

CREATE TEMPORARY TABLE aj_empty_tz (items Array(UInt8), tz String);
INSERT INTO aj_empty_tz VALUES ([], 'Invalid/Timezone'), ([1], 'UTC');
SELECT item, formatDateTime(toDateTime(0), '%F', tz)
FROM aj_empty_tz ARRAY JOIN items AS item
SETTINGS query_plan_lift_up_array_join = 1, enable_lazy_columns_replication = 1;
CREATE TEMPORARY TABLE aj_lambda_width (items Array(UInt64), s String);
INSERT INTO aj_lambda_width SELECT range(1000), repeat('a', 256);
SELECT sum(length(arrayMap(v -> substring(s, v + 1, 1), items)))
FROM aj_lambda_width ARRAY JOIN items AS item SETTINGS max_memory_usage = '100Mi';
