# Run by clickhouse_add_no_lto_sources in CFI builds, on the CFI bitcode of the sources that the build compiles without
# LTO. Fails if it has:
# - a CFI check: a call to llvm.type.test, llvm.public.type.test or llvm.type.checked.load;
# - type metadata on a global, i.e. a vtable that CFI and whole-program devirtualization need;
# - the address of a function with type metadata (a valid target of indirect calls), defined or declared: a function
#   compiled without LTO is not in the jump tables of the LTO link, so CFI rejects calls through its address.

# Sets <out> to the first line of <module> that matches <regex> outside quotes (llvm-dis escapes `"` in strings).
function (find_line out module regex)
    file (STRINGS "${module}" lines REGEX "${regex}")
    foreach (line IN LISTS lines)
        string (REGEX REPLACE "\"[^\"]*\"" "\"\"" code "${line}")
        if (code MATCHES "${regex}")
            set (${out} "${line}" PARENT_SCOPE)
            return ()
        endif ()
    endforeach ()
    set (${out} "" PARENT_SCOPE)
endfunction ()

foreach (object IN LISTS OBJECTS)
    # An object with CFI has two modules: llvm-dis writes them to <output>.0 and <output>.1, and nothing to stdout.
    set (output "${object}.ll")
    file (GLOB modules "${output}" "${output}.*")
    if (modules)
        file (REMOVE ${modules})
    endif ()
    execute_process (COMMAND "${LLVM_DIS}" "${object}" -o "${output}" RESULT_VARIABLE result)
    file (GLOB modules "${output}" "${output}.*")
    if (NOT result EQUAL 0 OR NOT modules)
        message (FATAL_ERROR "llvm-dis failed for ${object}")
    endif ()
    get_filename_component (source "${object}" NAME_WLE)
    foreach (module IN LISTS modules)
        find_line (found "${module}" "@llvm\\.(public\\.)?type\\.(test|checked\\.load)|^@.*, !type !")
        if (NOT found)
            file (STRINGS "${module}" functions REGEX "^(define .*|declare )!type ")
            foreach (function IN LISTS functions)
                string (REGEX REPLACE "^[^@]* @([-a-zA-Z$._0-9]+)\\(.*" "\\1" name "${function}")
                string (REGEX REPLACE "([.$])" "\\\\\\1" name "${name}")
                find_line (found "${module}" "@${name}([^-a-zA-Z$._0-9(]|$)")
                if (found)
                    break ()
                endif ()
            endforeach ()
        endif ()
        if (found)
            string (SUBSTRING "${found}" 0 500 line)
            message (FATAL_ERROR "${source} cannot be compiled without LTO, because CFI checks it:\n${line}")
        endif ()
    endforeach ()
    file (REMOVE ${modules})
endforeach ()
file (TOUCH "${STAMP}")
