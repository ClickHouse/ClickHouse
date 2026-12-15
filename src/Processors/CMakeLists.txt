if (ENABLE_TESTS OR ENABLE_BENCHMARKS)
    add_subdirectory(benchmarks)
    add_subdirectory(Executors/Runtime/benchmarks)
endif()

if (ENABLE_TESTS)
    add_subdirectory(Executors/Runtime/V2/tests)
endif()

if (ENABLE_FUZZING)
    add_subdirectory(fuzzers)
endif()
