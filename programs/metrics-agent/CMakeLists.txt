# A small standalone monitoring agent: collects `AsynchronousMetrics` and sends them to ClickHouse over HTTP(S).
# It is a separate binary (not a part of the `clickhouse` multi-tool) and is built only on request:
#     ninja clickhouse-metrics-agent
#
# It links only `clickhouse_common_io`, and the linker takes from it only the objects that are used
# (about a hundred, starting from `AsynchronousMetrics.cpp`), so the binary stays small.

clickhouse_add_executable (clickhouse-metrics-agent MetricsAgent.cpp)
target_link_libraries (clickhouse-metrics-agent PRIVATE clickhouse_common_io ch_contrib::zstd)
set_target_properties (clickhouse-metrics-agent PROPERTIES
    EXCLUDE_FROM_ALL TRUE
    # wasmtime is a dependency of `clickhouse_common_io`, but no wasmtime objects are linked, see `contrib/wasmtime-cmake`.
    CLICKHOUSE_WITHOUT_WASMTIME TRUE
    RUNTIME_OUTPUT_DIRECTORY ..)

if (BUILD_STRIPPED_BINARY)
    add_custom_target(clickhouse-metrics-agent-stripped
        COMMAND "${STRIP_PATH}" --strip-all -o "$<TARGET_FILE:clickhouse-metrics-agent>-stripped" "$<TARGET_FILE:clickhouse-metrics-agent>"
        DEPENDS clickhouse-metrics-agent
        COMMENT "Stripping clickhouse-metrics-agent binary" VERBATIM)
endif()
