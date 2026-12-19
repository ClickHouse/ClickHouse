# ClickStack is served at the /clickstack HTTP endpoint by `ClickStackUIRequestHandler`.
# Its files are embedded into the binary compressed, see `cmake/embed_compressed_resources.cmake`.
#
# To change the version of clickstack, simply
#   1. `cd contrib/clickstack`
#   2. `git checkout <version> # ex: 2.17.0`

include("${ClickHouse_SOURCE_DIR}/cmake/embed_compressed_resources.cmake")

add_embedded_compressed_resources(_clickstack_resources
    NAMESPACE "DB::ClickStack"
    HEADER "ClickStackResources.generated.h"
    SOURCE_DIR "${ClickHouse_SOURCE_DIR}/contrib/clickstack/out")

add_library(ch_contrib::clickstack_resources ALIAS _clickstack_resources)
