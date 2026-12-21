file (GLOB wyrd_sources CONFIGURE_DEPENDS Facade/*.cpp Testing/*.cpp Strategies/Random.cpp)

add_library (clickhouse_wyrd ${wyrd_sources})
target_link_libraries (clickhouse_wyrd PUBLIC clickhouse_common_io)

if (ENABLE_TESTS)
    file (GLOB strategy_sources CONFIGURE_DEPENDS Strategies/Mode.cpp Strategies/*/*.cpp)

    add_library (clickhouse_wyrd_enabled ${wyrd_sources} ${strategy_sources})
    target_compile_definitions (clickhouse_wyrd_enabled PUBLIC WYRD_ENABLED=1)
    target_compile_options (clickhouse_wyrd_enabled PUBLIC $<TARGET_PROPERTY:unit_tests_dbms,COMPILE_OPTIONS>)
    target_link_libraries (clickhouse_wyrd_enabled PUBLIC clickhouse_common_io ch_contrib::gtest)

    function (clickhouse_add_wyrd_tests)
        file (GLOB sources CONFIGURE_DEPENDS ${ARGN})
        foreach (source ${sources})
            cmake_path (NORMAL_PATH source)
            set_property (GLOBAL APPEND PROPERTY CLICKHOUSE_WYRD_TESTS_SOURCES ${source})
        endforeach ()
    endfunction ()

    clickhouse_add_wyrd_tests (tests/gtest_wyrd*.cpp)
endif ()
