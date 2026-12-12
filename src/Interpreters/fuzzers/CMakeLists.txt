clickhouse_add_executable(wasm_fuzzer wasm_fuzzer.cpp)
target_link_libraries(wasm_fuzzer PRIVATE dbms)

clickhouse_add_executable(wasm_memory_fuzzer wasm_memory_fuzzer.cpp)
target_link_libraries(wasm_memory_fuzzer PRIVATE dbms)

clickhouse_add_executable(optimized_regexp_fuzzer optimized_regexp_fuzzer.cpp)
target_link_libraries(optimized_regexp_fuzzer PRIVATE dbms)

if (TARGET ch_contrib::llvm AND ENABLE_EMBEDDED_COMPILER)
    clickhouse_add_executable(regexp_jit_differential_fuzzer regexp_jit_differential_fuzzer.cpp)
    target_link_libraries(regexp_jit_differential_fuzzer PRIVATE dbms)
endif()
