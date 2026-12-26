-- The initiator and both shards must agree on the type used to name the set for IN.
SELECT if(number = 1, 'a', if(number = 2, 'b', 'x')) IN ('a', 'b') AS r
FROM remote('127.0.0.1,127.0.0.1', numbers(3))
GROUP BY r
ORDER BY r
SETTINGS enable_parallel_replicas = 0, enable_analyzer = 1, optimize_if_chain_to_multiif = 1,
    optimize_if_transform_const_strings_to_lowcardinality = 1,
    optimize_if_transform_strings_to_enum = 0;
