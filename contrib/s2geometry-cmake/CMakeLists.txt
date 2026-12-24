option(ENABLE_S2_GEOMETRY "Enable S2 Geometry" ${ENABLE_LIBRARIES})

if (NOT ENABLE_S2_GEOMETRY)
    message(STATUS "Not using S2 Geometry")
    return()
endif()

set(S2_SOURCE_DIR "${ClickHouse_SOURCE_DIR}/contrib/s2geometry/src")

set(S2_SRCS
    "${S2_SOURCE_DIR}/s2/base/malloc_extension.cc"
    "${S2_SOURCE_DIR}/s2/encoded_s2point_vector.cc"
    "${S2_SOURCE_DIR}/s2/r2rect.cc"
    "${S2_SOURCE_DIR}/s2/s1angle.cc"
    "${S2_SOURCE_DIR}/s2/s1chord_angle.cc"
    "${S2_SOURCE_DIR}/s2/s1interval.cc"
    "${S2_SOURCE_DIR}/s2/s2cap.cc"
    "${S2_SOURCE_DIR}/s2/s2cell.cc"
    "${S2_SOURCE_DIR}/s2/s2cell_id.cc"
    "${S2_SOURCE_DIR}/s2/s2coords.cc"
    "${S2_SOURCE_DIR}/s2/s2debug.cc"
    "${S2_SOURCE_DIR}/s2/s2edge_crosser.cc"
    "${S2_SOURCE_DIR}/s2/s2edge_crossings.cc"
    "${S2_SOURCE_DIR}/s2/s2edge_distances.cc"
    "${S2_SOURCE_DIR}/s2/s2latlng.cc"
    "${S2_SOURCE_DIR}/s2/s2latlng_rect.cc"
    "${S2_SOURCE_DIR}/s2/s2measures.cc"
    "${S2_SOURCE_DIR}/s2/s2metrics.cc"
    "${S2_SOURCE_DIR}/s2/s2pointutil.cc"
    "${S2_SOURCE_DIR}/s2/s2predicates.cc"
    "${S2_SOURCE_DIR}/s2/util/coding/coder.cc"
    "${S2_SOURCE_DIR}/s2/util/coding/varint.cc"
    "${S2_SOURCE_DIR}/s2/util/math/exactfloat/bignum.cc"
    "${S2_SOURCE_DIR}/s2/util/math/exactfloat/exactfloat.cc"
)

add_library(_s2 ${S2_SRCS})
add_library(ch_contrib::s2 ALIAS _s2)

if (TARGET OpenSSL::SSL)
    target_link_libraries(_s2 PRIVATE OpenSSL::Crypto OpenSSL::SSL)
endif()

# Copied from contrib/s2geometry/CMakeLists
target_link_libraries(_s2 PRIVATE
    absl::base
    absl::btree
    absl::check
    absl::config
    absl::core_headers
    absl::flags
    absl::flags_reflection
    absl::log
    absl::memory
    absl::random_random
    absl::span
    absl::status
    absl::strings
    absl::synchronization
)

target_include_directories(_s2 SYSTEM BEFORE PUBLIC "${S2_SOURCE_DIR}/")
target_include_directories(_s2 SYSTEM PUBLIC "${ABSL_SOURCE_DIR}")
