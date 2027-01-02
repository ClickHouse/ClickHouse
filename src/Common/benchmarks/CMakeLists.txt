clickhouse_add_microbenchmark(integer_hash_tables_and_hashes
    SOURCES integer_hash_tables_and_hashes.cpp
    LIBRARIES
        clickhouse_common_io
        ch_contrib::farmhash
        ch_contrib::xxHash)

clickhouse_add_microbenchmark(orc_string_dictionary
    SOURCES orc_string_dictionary.cpp
    LIBRARIES common)

clickhouse_add_microbenchmark(benchmark_radix_sort
    SOURCES radix_sort.cpp
    LIBRARIES dbms)

clickhouse_add_microbenchmark(wrap_in_nullable
    SOURCES wrap_in_nullable.cpp
    LIBRARIES dbms)

clickhouse_add_microbenchmark(profile_events
    SOURCES profile_events.cpp
    LIBRARIES clickhouse_common_io)

clickhouse_add_microbenchmark(benchmark_stack_trace
    SOURCES stack_trace.cpp
    LIBRARIES clickhouse_common_io)

clickhouse_add_microbenchmark(benchmark_sched_getcpu
    SOURCES sched_getcpu.cpp
    LIBRARIES ${CMAKE_DL_LIBS})

clickhouse_add_microbenchmark(benchmark_sip_hash_strings
    SOURCES sip_hash_strings.cpp
    LIBRARIES clickhouse_common_io)

clickhouse_add_microbenchmark(benchmark_thread_pool
    SOURCES thread_pool.cpp
    LIBRARIES dbms)

clickhouse_add_microbenchmark(benchmark_time_shared_scheduler
    SOURCES time_shared_scheduler.cpp
    LIBRARIES dbms)

clickhouse_add_microbenchmark(benchmark_memory_tracker
    SOURCES memory_tracker.cpp
    LIBRARIES dbms)
