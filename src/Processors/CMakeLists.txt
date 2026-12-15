if (ENABLE_TESTS OR ENABLE_BENCHMARKS)
    add_subdirectory(benchmarks)
    add_subdirectory(Executors/Runtime/benchmarks)
endif()

if (ENABLE_FUZZING)
    add_subdirectory(Formats/fuzzers)
    add_subdirectory(fuzzers)
endif()
