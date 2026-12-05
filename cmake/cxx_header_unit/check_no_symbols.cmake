# Checks that importing the header unit adds no symbols to an object: an empty source that imports the header unit
# must have the same symbols as an empty source that does not. A listed header that defines a namespace-scope
# variable with internal linkage and a dynamic initializer fails this check: every importer would get a copy of it.
#
# Usage: cmake -DNM=<nm> -DIMPORTER=<object> -DBASELINE=<object> -DSTAMP=<file> -P check_no_symbols.cmake

foreach (kind IMPORTER BASELINE)
    execute_process (COMMAND "${NM}" -P "${${kind}}" OUTPUT_VARIABLE output COMMAND_ERROR_IS_FATAL ANY)
    string (REPLACE "\n" ";" lines "${output}")
    set (symbols_${kind})
    foreach (line IN LISTS lines)
        if (line MATCHES "^([^ ]+) ")
            list (APPEND symbols_${kind} "${CMAKE_MATCH_1}")
        endif ()
    endforeach ()
endforeach ()

set (extra ${symbols_IMPORTER})
if (symbols_BASELINE)
    list (REMOVE_ITEM extra ${symbols_BASELINE})
endif ()
if (extra)
    list (JOIN extra "\n  " extra)
    message (FATAL_ERROR "The header unit adds symbols to every source that imports it:\n  ${extra}\nRemove the headers that define them from cmake/cxx_header_unit/*.txt (see cmake/cxx_header_unit/README.md).")
endif ()
file (TOUCH "${STAMP}")
