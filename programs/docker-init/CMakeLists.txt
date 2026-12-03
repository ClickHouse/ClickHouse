set (CLICKHOUSE_DOCKER_INIT_SOURCES docker-init.cpp)

set (CLICKHOUSE_DOCKER_INIT_LINK
    PRIVATE
        clickhouse_common_config
        clickhouse_common_io
        dbms
)

clickhouse_program_add(docker-init)
