add_subdirectory (Deflate)
add_subdirectory (LZMA)
add_subdirectory (Bzip2)

if (ENABLE_EXAMPLES)
    add_subdirectory (examples)
endif ()

if (ENABLE_FUZZING)
    add_subdirectory (fuzzers)
endif ()
