if (SANITIZE STREQUAL "thread")
    set (SELF_EXTRACTING_ZSTD ch_contrib::zstd_no_tsan)
else ()
    set (SELF_EXTRACTING_ZSTD ch_contrib::zstd)
endif ()

# The compressor runs during the build, so a cross build uses the one of the nested native build
# (see `add_native_target`). It is written for POSIX, so there is none for Windows, where the build
# is always a cross build. What a self-extracting executable begins with, the decompressor, runs on
# the target, and there is one for Windows: see decompressor_windows.cpp.
if (NOT OS_WINDOWS)
    add_executable (pre_compressor compressor.cpp)
    target_include_directories(pre_compressor PRIVATE .)
    target_link_libraries(pre_compressor PUBLIC ${SELF_EXTRACTING_ZSTD})
endif ()

add_native_target (pre_compressor)

if (OS_WINDOWS)
    add_executable (decompressor decompressor_windows.cpp)
else ()
    add_executable (decompressor decompressor.cpp)
endif ()
target_include_directories(decompressor PRIVATE .)
target_link_libraries(decompressor PUBLIC ${SELF_EXTRACTING_ZSTD})

add_custom_target (compressor)

if (OS_WINDOWS)
    add_dependencies (compressor decompressor)
else ()
    add_dependencies (compressor pre_compressor decompressor)

    add_custom_command (TARGET compressor
        POST_BUILD
        COMMAND cat pre_compressor decompressor > compressor
        COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/post_build.sh >> compressor
        COMMAND chmod +x compressor
    )
endif ()
