#!/usr/bin/env bash

if [[ "$OSTYPE" == "darwin"* ]]
then
    # use GNU versions, their presence is ensured in cmake/tools.cmake
    GREP_CMD=ggrep
    FIND_CMD=gfind
else
    FIND_CMD='find'
    GREP_CMD='grep'
fi

ROOT_PATH="${1:-}"
if [[ -z "$ROOT_PATH" ]]; then
    ROOT_PATH="$(git rev-parse --show-toplevel)"
fi

LIBS_PATH="${ROOT_PATH}/contrib"

# Convert absolute paths under ROOT_PATH to repository-relative paths.
# Unnested example:
#   /workspace/clickhouse/contrib/zstd/LICENSE -> /contrib/zstd/LICENSE
# Nested contrib example:
#   /workspace/clickhouse/contrib/rapidjson/contrib/natvis/README.md
#   -> /contrib/rapidjson/contrib/natvis/README.md
# Keeping the full suffix avoids truncation when a dependency contains its own
# nested "contrib/" subtree.
to_relative_path() {
    local input_path="$1"
    if [[ "${input_path}" == "${ROOT_PATH}/"* ]]; then
        echo "${input_path#${ROOT_PATH}}"
    else
        echo "${input_path}"
    fi
}

# Print "<depth>\t<path>" of the files that can hold the license of a library (extra arguments go to find)
find_license_candidates() {
    local LIB="$1"
    shift
    LC_ALL=C ${FIND_CMD} "$LIB" "$@" -type f -and '(' -iname 'LICENSE*' -or -iname 'COPYING*' -or -iname 'COPYRIGHT*' -or -iname 'NOTICE' ')' -and -not '(' -iname '*.html' -or -iname '*.htm' -or -iname '*.rtf' -or -name '*.cpp' -or -name '*.h' -or -iname '*.json' ')' -printf "%d\t%p\n"
}

# Print the license file chosen among the "<depth>\t<path>" candidates on stdin
choose_license_file() {
    LC_ALL=C sort | LC_ALL=C awk '
        BEGIN { min_depth = 0 }
        { name = toupper($2); sub(/.*\//, "", name) }
        name ~ /LICENSE/ { if (!min_depth || $1 <= min_depth) { min_depth = $1; license = $2 } }
        name ~ /COPY/    { if (!min_depth || $1 <= min_depth) { min_depth = $1; copying = $2 } }
        name ~ /NOTICE/  { if (!min_depth || $1 <= min_depth) { min_depth = $1; notice = $2 } }
        END { if (license) { print license } else if (copying) { print copying } else { print notice } }'
}

# Function to process a single C/C++ library
process_library() {
    local LIB="$1"
    local LIB_NAME=$(basename "$LIB")

    # A file chosen among the top-level candidates is also chosen among all of them, so the whole tree
    # (some libraries are huge) is walked only if there is none.
    LIB_LICENSE=$(find_license_candidates "$LIB" -maxdepth 1 | choose_license_file)
    if [ -z "$LIB_LICENSE" ]
    then
        LIB_LICENSE=$(find_license_candidates "$LIB" | choose_license_file)
    fi

    if [ -n "$LIB_LICENSE" ]
    then
        LICENSE_TYPE=$(
        (${GREP_CMD} -q -F 'Apache' "$LIB_LICENSE" &&
         echo "Apache") ||
        (${GREP_CMD} -q -F 'Boost' "$LIB_LICENSE" &&
         echo "Boost") ||
        (${GREP_CMD} -q -i -P 'public\s*domain|CC0 1\.0 Universal' "$LIB_LICENSE" &&
         echo "Public Domain") ||
        (${GREP_CMD} -q -F 'BSD' "$LIB_LICENSE" &&
         echo "BSD") ||
        (${GREP_CMD} -q -F 'Lesser General Public License' "$LIB_LICENSE" &&
         echo "LGPL") ||
        (${GREP_CMD} -q -F 'General Public License' "$LIB_LICENSE" &&
         echo "GPL") ||
        (${GREP_CMD} -q -i -F 'The origin of this software must not be misrepresented' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'Altered source versions must be plainly marked as such' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'This notice may not be removed or altered' "$LIB_LICENSE" &&
         echo "zLib") ||
        (${GREP_CMD} -q -i -F 'This program, "bzip2", the associated library "libbzip2"' "$LIB_LICENSE" &&
         echo "bzip2") ||
        (${GREP_CMD} -q -i -F 'Permission is hereby granted, free of charge, to any person' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'The above copyright notice and this permission notice shall be' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND' "$LIB_LICENSE" &&
         echo "MIT") ||
        (${GREP_CMD} -q -i -F 'MIT License' "$LIB_LICENSE" &&
         echo "MIT") ||
        (${GREP_CMD} -q -F 'PostgreSQL' "$LIB_LICENSE" &&
         echo "PostgreSQL") ||
        (${GREP_CMD} -q -i -F 'Permission to use, copy, modify, and distribute this software for any purpose' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'the name of a copyright holder shall not' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND' "$LIB_LICENSE" &&
         echo "MIT/curl") ||
        (${GREP_CMD} -q -i -F 'OpenLDAP Public License' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'Version 2.8' "$LIB_LICENSE" &&
         echo "OpenLDAP Version 2.8") ||
        (${GREP_CMD} -q -i -F 'Redistributions of source code must retain the above copyright' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'Redistributions in binary form must reproduce' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'Neither the name' "$LIB_LICENSE" &&
         echo "BSD 3-clause") ||
        (${GREP_CMD} -q -i -F 'Redistributions of source code must retain the above copyright' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'Redistributions in binary form must reproduce' "$LIB_LICENSE" &&
         echo "BSD 2-clause") ||
        (${GREP_CMD} -q -i -F 'Permission to use, copy, modify, and distribute this software' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'documentation for any purpose and without fee is hereby granted' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'the above copyright notice appear in all copies and that both that copyright' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'notice and this permission notice appear in supporting documentation' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'not be used in advertising or publicity pertaining' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'distribution of the software without specific, written prior permission' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'makes no representations about the suitability of this software' "$LIB_LICENSE" &&
         echo "HPND") ||
        (${GREP_CMD} -q -i -F 'Permission to use, copy, modify, and/or distribute this software' "$LIB_LICENSE" &&
         ${GREP_CMD} -q -i -F 'with or without fee is hereby granted' "$LIB_LICENSE" &&
         echo "ISC") ||
        (${GREP_CMD} -q -i -F 'machine-executable object code generated by' "$LIB_LICENSE" &&
         echo "Boost") ||
        # nvcomp, which is not in the repository: a build with `ENABLE_GPU` has it unpacked into `contrib/nvcomp`.
        (${GREP_CMD} -q -F 'LICENSE AGREEMENT FOR NVIDIA SOFTWARE DEVELOPMENT KITS' "$LIB_LICENSE" &&
         echo "NVIDIA SDK") ||
        echo "Unknown")

        if [ "$LICENSE_TYPE" == "GPL" ]
        then
            echo "Fatal error: General Public License found in ${LIB_NAME}." >&2
            exit 1
        fi

        if [ "$LICENSE_TYPE" == "Unknown" ]
        then
            echo "Fatal error: sources with unknown license found in ${LIB_NAME}." >&2
            exit 1
        fi

        RELATIVE_PATH=$(to_relative_path "$LIB_LICENSE")

        echo -e "$LIB_NAME\t$LICENSE_TYPE\t$RELATIVE_PATH"
    fi

    # Some libraries keep the licenses of the components they bundle (e.g. `rapidhash` in `zxc`)
    # in a separate file next to the main license; list it as well so that these notices are not lost.
    if [ -f "${LIB}/THIRD_PARTY_NOTICES" ]
    then
        echo -e "$LIB_NAME\tThird-party notices\t$(to_relative_path "${LIB}/THIRD_PARTY_NOTICES")"
    fi

    # The archive of nvcomp keeps them in `NOTICE` instead, along with the attribution requirements for redistributing them.
    if [ "${LICENSE_TYPE:-}" == "NVIDIA SDK" ] && [ -f "${LIB}/NOTICE" ]
    then
        echo -e "$LIB_NAME\tThird-party notices\t$(to_relative_path "${LIB}/NOTICE")"
    fi
}

# Function to process a single Rust crate
# It runs for every vendored crate on every CMake run, so it uses only shell builtins (no forks).
process_rust_crate() {
    local dependency="$1"
    local FOLDER="${dependency%/*}"

    # Crate names follow `some-crate-name-1.0.0` pattern.
    CRATE="${FOLDER##*/}"
    NAME="${CRATE%-*}"

    # The values of all `license = "..."` lines, one per line (as `grep 'license = "' | cut -d '"' -f2`).
    local line value
    LICENSE_TYPE=""
    while IFS= read -r line || [[ -n "$line" ]]; do
        if [[ "$line" == *'license = "'* ]]; then
            value="${line#*\"}"
            LICENSE_TYPE+="${value%%\"*}"$'\n'
        fi
    done < "$dependency"
    while [[ "$LICENSE_TYPE" == *$'\n' ]]; do
        LICENSE_TYPE="${LICENSE_TYPE%$'\n'}"
    done

    local known_licenses='MIT|Apache|MPL|ISC|BSD|Unicode|Zlib|CC0-1.0|CDLA-Permissive|BSL-1.0'
    local unrecognized=0
    while IFS= read -r line; do
        if ! [[ "$line" =~ $known_licenses ]]; then
            echo "$line"
            unrecognized=1
        fi
    done <<< "${LICENSE_TYPE}"
    if [ "$unrecognized" == 1 ];
    then
        echo "Fatal error: unrecognized licenses ($LICENSE_TYPE) in the Rust code" >&2
        exit 1
    fi

    LICENSE_PATH=""
    declare -a arr=(
      "LICENSE"
      "LICENCE"
      "LICENSE.md"
      "LICENSE.txt"
      "LICENSE.TXT"
      "COPYING"
      "LICENSE_APACHE"
      "LICENSE-APACHE"
      "license-apache-2.0"
      "LICENSES/Apache-2.0.txt"
      "LICENSE-MIT"
      "LICENSE-MIT.txt"
      "LICENSE-MIT.md"
      "LICENSE.MIT"
      "LICENSE_A2"
      "LICENSE_CC0"
      "LICENSE_A2LLVM"
      "LICENSE-0BSD.txt"
    )
    for possible_path in "${arr[@]}"
    do
        if test -f "${FOLDER}/${possible_path}";
        then
            LICENSE_PATH="${FOLDER}/${possible_path}"
            break
        fi
    done

    if [ -z "${LICENSE_PATH}" ];
    then
        # It's important that we match exactly the license that we want for those projects that don't include a LICENSE file
        if [ "$LICENSE_TYPE" == "Apache-2.0" ] ||
           [ "$LICENSE_TYPE" == "MIT OR Apache-2.0" ] ||
           [ "$LICENSE_TYPE" == "MIT/Apache-2.0" ] ||
           [ "$LICENSE_TYPE" == "MIT OR Apache-2.0 OR LGPL-2.1-or-later" ] ||
           [ "$LICENSE_TYPE" == "Zlib OR Apache-2.0 OR MIT" ] ||
           [ "$LICENSE_TYPE" == "Zlib OR MIT OR Apache-2.0" ] ||
           [ "$LICENSE_TYPE" == "Apache-2.0 OR BSL-1.0 OR MIT" ] ||
           [ "$LICENSE_TYPE" == "Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT" ] ||
           [ "$LICENSE_TYPE" == "Apache-2.0 WITH LLVM-exception" ] ||
           [ "$LICENSE_TYPE" == "Apache-2.0/MIT" ];
        then
            LICENSE_PATH="/utils/list-licenses/Apache-2.0.txt"
        elif [ "$LICENSE_TYPE" == "BSL-1.0" ]
        then
            # NOTE: this should be Boost Software License not Business Software License (BUSL)
            LICENSE_PATH="/utils/list-licenses/BSL-1.0.txt"
        elif [ "$LICENSE_TYPE" == "MIT" ]
        then
            LICENSE_PATH="/utils/list-licenses/MIT.txt"
        elif [ "$LICENSE_TYPE" == "MPL-2.0" ] || [ "$LICENSE_TYPE" == "MPL-2.0+" ];
        then
            LICENSE_PATH="/utils/list-licenses/MPL-2.0.txt"
        elif [ "$LICENSE_TYPE" == "BSD-3-Clause" ] ||
             [ "$LICENSE_TYPE" == "GPL-2.0-only OR BSD-3-Clause" ];
        then
            LICENSE_PATH="/utils/list-licenses/BSD-3-Clause.txt"
        elif [ "$LICENSE_TYPE" == "ISC" ]
        then
            LICENSE_PATH="/utils/list-licenses/ISC.txt"
        else
            echo "Could not find a valid license file for \"${LICENSE_TYPE}\" in $FOLDER" >&2
            ls "$FOLDER" >&2
            exit 1
        fi
    fi

    # As to_relative_path, without a subshell.
    if [[ "${LICENSE_PATH}" == "${ROOT_PATH}/"* ]]; then
        RELATIVE_PATH="${LICENSE_PATH#${ROOT_PATH}}"
    else
        RELATIVE_PATH="${LICENSE_PATH}"
    fi
    echo -e "$NAME\t$LICENSE_TYPE\t$RELATIVE_PATH"
}

# Export functions and variables for parallel execution
export -f to_relative_path find_license_candidates choose_license_file process_library process_rust_crate
export GREP_CMD FIND_CMD ROOT_PATH LIBS_PATH

# Use xargs for parallel processing (fall back to 4 jobs if nproc not available)
JOBS=$(nproc 2>/dev/null || echo 4)

# Process the Rust crates in the background, at the same time as the C/C++ libraries.
rust_output_file=$(mktemp)
trap 'rm -f "${rust_output_file}"' EXIT
${FIND_CMD} "${LIBS_PATH}/rust_vendor/" -name 'Cargo.toml' -print0 | xargs -0 -P "${JOBS}" -n 64 bash -c 'for dependency in "$@"; do process_rust_crate "$dependency"; done' _ > "${rust_output_file}" &
rust_pid=$!

# Process C/C++ libraries in parallel
libs=$(echo "${ROOT_PATH}/base/poco"; (${FIND_CMD} "${LIBS_PATH}" -mindepth 1 -maxdepth 1 -type d -not -name '*-cmake' -not -name 'rust_vendor' -not -name 'target' | LC_ALL=C sort) )

# Process in parallel and preserve deterministic output.
c_cpp_output=$(printf '%s\n' "$libs" | xargs -P "${JOBS}" -I {} bash -c 'process_library "$@"' _ {})
c_cpp_status=$?
if [ "${c_cpp_status}" -ne 0 ]
then
    kill "${rust_pid}" 2>/dev/null
    wait "${rust_pid}"
    exit "${c_cpp_status}"
fi
# The licenses of libraries whose code was adapted into the sources of ClickHouse rather than kept in `contrib`.
# The line editor of the client (`src/Client/LineEditor`) is written after `replxx`.
# The functions `sqidEncode` and `sqidDecode` (`src/Functions/sqid.cpp`) embed the blocklist of `sqids-blocklist`.
# The Floyd-Rivest selection of `::nth_element` and `::partial_sort` (`base/base/floyd_rivest_select.h`) is adapted from `miniselect`.
# The half precision conversions of `usearch` (`contrib/usearch-cmake/include/fp16/fp16.h`) are adapted from `FP16`.
# The function `wyHash64` (`src/Common/wyhash.h`) is adapted from `wyhash`.
# The encoder of the bzip2 format (`src/IO/Bzip2`) makes the same decisions as `libbzip2`, the code for them is ported from it.
adapted_output=$(printf 'replxx\tBSD 3-clause\t/src/Client/LineEditor/LICENSE.replxx.md\nsqids-blocklist\tMIT\t/src/Functions/LICENSE.sqids.md\nminiselect\tBoost\t/base/base/LICENSE.miniselect.md\nFP16\tMIT\t/contrib/usearch-cmake/include/fp16/LICENSE.FP16.md\nwyhash\tPublic Domain\t/src/Common/LICENSE.wyhash.md\nbzip2\tbzip2\t/src/IO/Bzip2/LICENSE.bzip2.md')
c_cpp_output=$(printf '%s\n%s' "${c_cpp_output}" "${adapted_output}")

if [ -n "${c_cpp_output}" ]
then
    printf '%s\n' "${c_cpp_output}" | sed '/^$/d' | LC_ALL=C sort
fi

# The notices of third parties for what is in the source tree of ClickHouse itself and not in `contrib`:
# the algorithms that the geometry kernel follows, and the EPSG Dataset that its table of coordinate reference systems
# is derived from (the terms of use of the dataset require that everyone who receives the data receives the notice).
GEOMETRY_NOTICES="${ROOT_PATH}/src/Common/Geometry/THIRD_PARTY_NOTICES"
if [ ! -f "${GEOMETRY_NOTICES}" ]
then
    echo "Fatal error: ${GEOMETRY_NOTICES} is not found." >&2
    kill "${rust_pid}" 2>/dev/null
    wait "${rust_pid}"
    exit 1
fi
echo -e "geometry\tThird-party notices\t$(to_relative_path "${GEOMETRY_NOTICES}")"

wait "${rust_pid}"
rust_status=$?
if [ "${rust_status}" -ne 0 ]
then
    exit "${rust_status}"
fi
if [ -s "${rust_output_file}" ]
then
    LC_ALL=C sort "${rust_output_file}"
fi
