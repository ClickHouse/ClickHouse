clickhouse_add_executable (string-granule-replay EXCLUDE_FROM_ALL
    main.cpp
    ${ClickHouse_SOURCE_DIR}/src/DataTypes/Serializations/StringGranule.cpp
    ReplayStreams.cpp
    ReplayCodec.cpp
)
target_include_directories (string-granule-replay PRIVATE .)
target_link_libraries (string-granule-replay PRIVATE clickhouse_common_io ch_contrib::lz4 ch_contrib::zstd)
