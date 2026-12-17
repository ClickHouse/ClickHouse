# A standalone project, not part of the ClickHouse build. See `README.md`.

cmake_minimum_required(VERSION 3.24)
project(sirius_backend LANGUAGES C CXX)

option(SIRIUS_BACKEND_FAKE_ENGINE "Build without Sirius. Every plan then returns one row with its size" OFF)

# Boost.Beast and nanoarrow come from the ClickHouse checkout.
set(CONTRIB_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../../contrib")
# `libsirius` carries its own nanoarrow. The prefix keeps the two copies apart at link time.
set(NANOARROW_NAMESPACE "SiriusBackend")
set(NANOARROW_IPC ON)
add_subdirectory("${CONTRIB_DIR}/nanoarrow" nanoarrow EXCLUDE_FROM_ALL)
find_package(Threads REQUIRED)

add_executable(sirius-backend sirius_backend.cpp)
target_compile_features(sirius-backend PRIVATE cxx_std_23)
target_include_directories(sirius-backend SYSTEM PRIVATE "${CONTRIB_DIR}/boost")
target_link_libraries(sirius-backend PRIVATE nanoarrow::nanoarrow nanoarrow::nanoarrow_ipc Threads::Threads)

if(SIRIUS_BACKEND_FAKE_ENGINE)
    target_compile_definitions(sirius-backend PRIVATE SIRIUS_BACKEND_FAKE_ENGINE=1)
else()
    find_package(sirius REQUIRED CONFIG)
    target_link_libraries(sirius-backend PRIVATE sirius::sirius)
endif()
