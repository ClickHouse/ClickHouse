#!/usr/bin/env bash
#
# A compiler launcher for reproducible builds (see ENABLE_BUILD_PATH_MAPPING):
#
#     relative_source_path.sh [<launcher>...] <compiler> <arguments>... -c [<options>...] <source> [<arguments>...]
#
# It runs the command with relative paths instead of the absolute paths in the source directory (the parent of the directory of
# this script): the source file (the first argument after `-c` that is not an option, as in the commands of CMake,
# `-c <source>`, sometimes followed by options of the source file, and of the `cc` crate, `-c <assembler options> <source>`)
# and the directories of headers (`-I`, `-isystem`, `--sysroot` and so on).
#
# Clang writes the path of the source file, exactly as it is on the command line, into the module as `source_filename`, and
# names the types of lambdas after the paths of their headers as they were found (`(lambda at <path>:<line>:<column>)`).
# `-ffile-prefix-map` does not apply to either. With LTO, the module goes into the object file, and the paths into the hashes
# of the module and of its internal symbols, and so into the names of the internal symbols that ThinLTO promotes, such as
# `foo.llvm.1234`. CMake gives the compiler absolute paths, so the binary would depend on the directories of the checkout and
# of the build.
#
# There are two cases:
#
# 1. The working directory is a build directory: it has the link `.clickhouse-source` to the source directory, made by
#    CMake. A path in the working directory, such as a generated header, is given relative to it, exactly as CMake names it in
#    `build.ninja`: otherwise Ninja would see the header in a dependency file as another file than the output of the command
#    that generates it, and would not rebuild the objects including it after it changes. Another path in the source directory
#    is given through the link, `.clickhouse-source/src/...`, which is the same wherever the build directory is.
#
# 2. The working directory is in the source directory, as for the build scripts of Rust crates (the `cc` crate), which run in
#    the directory of the crate. A path in the source directory is given relative to the working directory, such as
#    `../../../contrib/...`. A path in the build directory (`CLICKHOUSE_BUILD_DIR`) is left as is: the flags map it with
#    `-ffile-prefix-map`.
#
# The prefix of the relative paths (`.clickhouse-source/` or `../...`) is mapped to nothing with `-ffile-prefix-map`, so the
# debug info, `__FILE__` and `__builtin_FILE` have the same paths, relative to the source directory, as with an absolute path.
# In other cases the command runs unchanged.

source_dir="${BASH_SOURCE[0]%/cmake/relative_source_path.sh}"
physical_source_dir=$(cd "$source_dir" && pwd -P) || exit 1
physical_working_dir=$(pwd -P) || exit 1
logical_working_dir="${PWD:-$physical_working_dir}"

link_name=".clickhouse-source"

# Sets `rest` to the path below the directory and returns 0 if the path is the directory or in it.
path_in()
{
    case "$1" in
        "$2") rest=""; return 0 ;;
        "$2/"*) rest="${1#"$2/"}"; return 0 ;;
    esac
    return 1
}

if [ -L "$physical_working_dir/$link_name" ] && [ "$(cd "$physical_working_dir/$link_name" && pwd -P)" = "$physical_source_dir" ]
then
    mode=build
    prefix="$link_name/"
else
    case "$physical_working_dir/" in
        "$physical_source_dir/"*) ;;
        *) exec "$@" ;;
    esac
    mode=source
    # The path from the working directory to the source directory: `../` for every component below it.
    prefix=""
    IFS=/ read -r -a components <<< "${physical_working_dir#"$physical_source_dir"}"
    for component in "${components[@]}"
    do
        if [ -n "$component" ]
        then
            prefix+="../"
        fi
    done
fi

# Sets `result` to the path to give to the compiler instead of the argument, or to nothing to keep it.
relative_path()
{
    result=""
    if path_in "$1" "$logical_working_dir" || path_in "$1" "$physical_working_dir"
    then
        result="${rest:-.}"
        return
    fi
    if [ "$mode" = source ] && [ -n "$CLICKHOUSE_BUILD_DIR" ] && path_in "$1" "$CLICKHOUSE_BUILD_DIR"
    then
        return
    fi
    if path_in "$1" "$source_dir" || path_in "$1" "$physical_source_dir"
    then
        if [ -n "$rest" ]
        then
            result="$prefix$rest"
        else
            result="${prefix:-.}"
        fi
    fi
}

args=()
rewritten=0
after_c=0
source_found=0
expect_path=0
for arg in "$@"
do
    if [ "$expect_path" -eq 1 ]
    then
        # The separate value of an option below.
        expect_path=0
        relative_path "$arg"
        if [ -n "$result" ]
        then
            arg="$result"
            rewritten=1
        fi
    else
        case "$arg" in
            # Options with a path as the next argument: the headers found by them have the paths through which they are found.
            -I|-isystem|-iquote|-idirafter|-include|-imacros|-isysroot|--sysroot)
                expect_path=1
                ;;
            -c)
                after_c=1
                ;;
            -I/*|-isystem/*|-iquote/*|-idirafter/*|-isysroot/*|--sysroot=/*)
                case "$arg" in
                    --sysroot=*) option="--sysroot=" ;;
                    -isystem*) option="-isystem" ;;
                    -iquote*) option="-iquote" ;;
                    -idirafter*) option="-idirafter" ;;
                    -isysroot*) option="-isysroot" ;;
                    *) option="-I" ;;
                esac
                relative_path "${arg#"$option"}"
                if [ -n "$result" ]
                then
                    arg="$option$result"
                    rewritten=1
                fi
                ;;
            -*)
                ;;
            *)
                # The source file: the first argument after `-c` that is not an option.
                if [ "$after_c" -eq 1 ] && [ "$source_found" -eq 0 ]
                then
                    source_found=1
                    relative_path "$arg"
                    if [ -n "$result" ]
                    then
                        arg="$result"
                        rewritten=1
                    fi
                fi
                ;;
        esac
    fi
    args+=("$arg")
done

if [ "$rewritten" -eq 0 ]
then
    exec "$@"
fi

if [ -n "$prefix" ]
then
    args+=("-ffile-prefix-map=$prefix=")
fi
exec "${args[@]}"
