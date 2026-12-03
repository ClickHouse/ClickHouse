if (SANITIZE STREQUAL "thread")
    set (SELF_EXTRACTING_ZSTD ch_contrib::zstd_no_tsan)
else ()
    set (SELF_EXTRACTING_ZSTD ch_contrib::zstd)
endif ()

add_executable (pre_compressor compressor.cpp)
target_include_directories(pre_compressor PRIVATE .)
target_link_libraries(pre_compressor PUBLIC ${SELF_EXTRACTING_ZSTD})

add_native_target (pre_compressor)

add_executable (decompressor decompressor.cpp)
target_include_directories(decompressor PRIVATE .)
target_link_libraries(decompressor PUBLIC ${SELF_EXTRACTING_ZSTD})

add_custom_target (compressor)
add_dependencies (compressor pre_compressor decompressor)

add_custom_command (TARGET compressor
    POST_BUILD
    COMMAND cat pre_compressor decompressor > compressor
    COMMAND bash ${CMAKE_CURRENT_SOURCE_DIR}/post_build.sh >> compressor
    COMMAND chmod +x compressor
)
