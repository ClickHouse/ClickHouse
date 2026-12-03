# Converts the list of the functions that run at startup (`programs/startup_symbol_order.txt`) to a temporal
# profile in the text format of LLVM, for `--irpgo-profile` and `--bp-startup-sort=function` of `lld`.
# See README.md.
#
# Usage: cmake -DINPUT=<the list> -DOUTPUT=<the profile> -P make_profile.cmake

file (READ "${INPUT}" names)
string (STRIP "${names}" names)

# In the text format, the names of a trace are separated by commas, a line that starts with `#` is a comment,
# one with `:` is a header, and after the counters of a record, a line that starts with `$` or with a number
# belongs to that record. `generate.py` does not write such names.
if (names MATCHES "[^A-Za-z0-9_.$\n]" OR names MATCHES "(^|\n)[^A-Za-z_]")
    message (FATAL_ERROR "${INPUT}: a function name with unexpected characters, the list cannot be converted to a profile")
endif ()

# One trace with all the functions in the order of the list.
string (REPLACE "\n" "," trace "${names}")
# The reader takes the names from the records of the functions:
# the name, the hash of the function, the number of counters, the counter.
string (REPLACE "\n" "\n0\n1\n1\n\n" records "${names}")

file (WRITE "${OUTPUT}" ":ir
:temporal_prof_traces
# The number of traces:
1
# The size of the trace stream:
1
# The weight of the trace:
1
${trace}

${records}
0
1
1
")
