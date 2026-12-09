add_library (mysqlxx
    Authentication.cpp
    Connection.cpp
    PacketChannel.cpp
    Query.cpp
    ResultBase.cpp
    UseQueryResult.cpp
    Row.cpp
    SSLParams.cpp
    Transport.cpp
    Value.cpp
    Pool.cpp
    PoolFactory.cpp
    PoolWithFailover.cpp
)

target_include_directories (mysqlxx PUBLIC .)

target_link_libraries (mysqlxx
    clickhouse_common_io
    OpenSSL::SSL
    OpenSSL::Crypto
)

add_library(ch::mysqlxx ALIAS mysqlxx)

if (ENABLE_FUZZING)
    add_subdirectory(fuzzers)
endif()
