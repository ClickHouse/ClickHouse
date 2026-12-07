# The SQL Console is served at the /ui HTTP endpoint by `SQLConsoleUIRequestHandler`.
# Its files are embedded into the binary compressed, see `cmake/embed_compressed_resources.cmake`.
#
# To change the version of sql-console, simply
#   1. `cd contrib/sql-console`
#   2. `git checkout <version>`

include("${ClickHouse_SOURCE_DIR}/cmake/embed_compressed_resources.cmake")

set(SQL_CONSOLE_SOURCE_DIR "${ClickHouse_SOURCE_DIR}/contrib/sql-console/dist-standalone")

set(index_html "${SQL_CONSOLE_SOURCE_DIR}/index.html")
if(EXISTS "${index_html}")
    file(READ "${index_html}" index_html_content LIMIT 65536)
    if(NOT index_html_content MATCHES "/ui/")
        message(FATAL_ERROR
            "SQL Console assets must be built with base path `/ui/`. "
            "Rebuild the standalone bundle with `STANDALONE_BASE_PATH=/ui/`.")
    endif()
endif()

add_embedded_compressed_resources(_sql_console_resources
    NAMESPACE "DB::SQLConsole"
    HEADER "SQLConsoleResources.generated.h"
    SOURCE_DIR "${SQL_CONSOLE_SOURCE_DIR}")

add_library(ch_contrib::sql_console_resources ALIAS _sql_console_resources)
