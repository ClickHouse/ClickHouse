set (CLICKHOUSE_OBFUSCATOR_SOURCES Obfuscator.cpp)

set (CLICKHOUSE_OBFUSCATOR_LINK
    PRIVATE
        boost::program_options
        clickhouse_aggregate_functions
        clickhouse_functions
        clickhouse_table_functions
        dbms
)

clickhouse_program_add(obfuscator)
