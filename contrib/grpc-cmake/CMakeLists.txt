set(ENABLE_GRPC_DEFAULT ${ENABLE_LIBRARIES})
option(ENABLE_GRPC "Use gRPC" ${ENABLE_GRPC_DEFAULT})

if(NOT ENABLE_GRPC)
  message(STATUS "Not using gRPC")
  return()
endif()

set(CMAKE_CXX_STANDARD 17)

set(_gRPC_SOURCE_DIR "${ClickHouse_SOURCE_DIR}/contrib/grpc")
set(_gRPC_BINARY_DIR "${ClickHouse_BINARY_DIR}/contrib/grpc")

if(TARGET OpenSSL::SSL)
  set(gRPC_USE_UNSECURE_LIBRARIES FALSE)

  add_definitions(-DOPENSSL_NO_ENGINE)
else()
  set(gRPC_USE_UNSECURE_LIBRARIES TRUE)
endif()

# Resolve names with the native resolver, which uses `getaddrinfo`, rather than with `c-ares`, which sends DNS
# queries by itself: the server applies `remote_url_allow_hosts` in `getaddrinfo` (src/Common/NameResolutionFilter.cpp).
add_definitions(-DGRPC_ARES=0)

include(grpc.cmake)
include(protobuf_generate_grpc.cmake)

# gRPC registers every subsystem into its core configuration from a static initializer
# (`BuildCoreConfiguration`), so the linker cannot discard the ones that are never used: the
# registration is a reference to them. xDS (resolver, load balancing policies, RBAC, fault injection,
# external processing and GCP authentication filters, default channel credentials for the bootstrap
# config) and the RLS load balancing policy only act on an xDS bootstrap config or on a service config
# that asks for them. ClickHouse serves gRPC and opens plain channels, and provides neither.
# These switches of gRPC leave them out of the registry, which removes about 2.4 MiB from the binary.
foreach (target grpc grpc_unsecure)
  target_compile_definitions(${target} PRIVATE GRPC_NO_XDS GRPC_NO_RLS)
endforeach()

if (OS_SUNOS)
  # illumos declares FIONREAD in sys/filio.h rather than sys/ioctl.h.
  foreach (target grpc grpc_unsecure)
    target_compile_options(${target} PRIVATE "SHELL:-include sys/filio.h")
  endforeach()
endif()

set(gRPC_INCLUDE_DIRS "${ClickHouse_SOURCE_DIR}/contrib/grpc/include")
if(gRPC_USE_UNSECURE_LIBRARIES)
  set(gRPC_LIBRARIES grpc_unsecure grpc++_unsecure)
else()
  set(gRPC_LIBRARIES grpc grpc++)
endif()
add_library(_ch_contrib_grpc INTERFACE)
target_link_libraries(_ch_contrib_grpc INTERFACE ${gRPC_LIBRARIES})
target_include_directories(_ch_contrib_grpc SYSTEM INTERFACE ${gRPC_INCLUDE_DIRS})
add_library(ch_contrib::grpc ALIAS _ch_contrib_grpc)
