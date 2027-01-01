set (SRCS
    AbstractConfigurationComparison.cpp
    ConfigProcessor.cpp
    ConfigurationWithUsageTracking.cpp
    getClientConfigPath.cpp
    getConfigPath.cpp
    getLocalConfigPath.cpp
    ConfigReloader.cpp
    YAMLParser.cpp
    ConfigHelper.cpp
    parseConnectionCredentials.cpp
)

add_library(clickhouse_common_config ${SRCS})
target_link_libraries(clickhouse_common_config
    PUBLIC
        clickhouse_common_zookeeper_base
        clickhouse_common_zookeeper
        common
        Poco::XML
    PRIVATE
        clickhouse_xml
)

if (TARGET ch_contrib::yaml_cpp)
    target_link_libraries(clickhouse_common_config PRIVATE ch_contrib::yaml_cpp)
endif()
