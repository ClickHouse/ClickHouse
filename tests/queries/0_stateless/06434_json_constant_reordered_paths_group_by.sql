-- Equal JSON constants with paths in a different order must get the same name.

SELECT cityHash64(number, '{"a":1,"b":2}'::JSON) = cityHash64(toUInt64(0), '{"a":1,"b":2}'::JSON) FROM numbers(1) GROUP BY cityHash64(number, '{"b":2,"a":1}'::JSON);
SELECT cityHash64(number, '{"a":1,"b":2,"c":3}'::JSON(a UInt32)) = cityHash64(toUInt64(0), '{"a":1,"b":2,"c":3}'::JSON(a UInt32)) FROM numbers(1) GROUP BY cityHash64(number, '{"c":3,"b":2,"a":1}'::JSON(a UInt32));
SELECT cityHash64(number, '{"a":1,"b":2,"c":3}'::JSON(max_dynamic_paths=1)) = cityHash64(toUInt64(0), '{"a":1,"b":2,"c":3}'::JSON(max_dynamic_paths=1)) FROM numbers(1) GROUP BY cityHash64(number, '{"c":3,"b":2,"a":1}'::JSON(max_dynamic_paths=1));
SELECT cityHash64(number, '{"a":1,"b":2}'::JSON::Dynamic(max_types=0)) = cityHash64(toUInt64(0), '{"a":1,"b":2}'::JSON::Dynamic(max_types=0)) FROM numbers(1) GROUP BY cityHash64(number, '{"b":2,"a":1}'::JSON::Dynamic(max_types=0));
