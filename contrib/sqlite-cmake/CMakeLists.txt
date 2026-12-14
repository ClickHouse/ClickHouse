option(ENABLE_SQLITE "Enable sqlite" ${ENABLE_LIBRARIES})

if (NOT ENABLE_SQLITE)
    message(STATUS "Not using sqlite")
    return()
endif()

set (LIBRARY_DIR "${ClickHouse_SOURCE_DIR}/contrib/sqlite-amalgamation")

set(SRCS ${LIBRARY_DIR}/sqlite3.c)

add_library(_sqlite ${SRCS})
# Without these, the 'localtime' and 'utc' modifiers of the SQLite date and time functions call `localtime`,
# which base/harmful traps: SELECT * FROM sqlite('file.db', query('SELECT datetime(''now'', ''localtime'')'))
# (Not for Windows: its C runtime has no `localtime_r` and `gmtime_r`, and base/harmful is not linked there.)
if (NOT OS_WINDOWS)
    target_compile_definitions(_sqlite PRIVATE HAVE_LOCALTIME_R=1 HAVE_GMTIME_R=1)
endif ()
target_include_directories(_sqlite SYSTEM PUBLIC "${LIBRARY_DIR}")
add_library(ch_contrib::sqlite ALIAS _sqlite)
