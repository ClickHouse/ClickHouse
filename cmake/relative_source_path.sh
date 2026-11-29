#!/usr/bin/env bash
#
# A compiler launcher for reproducible builds (see ENABLE_BUILD_PATH_MAPPING):
#
#     relative_source_path.sh [<launcher>...] <compiler> <arguments>... -c [<options>...] <source> [<arguments>...]
#
# It runs the command with the paths in the source directory, the parent of the directory of this script, given relative to the
# working directory, if it is in the source directory too: the source file (the first argument after `-c` that is not an
# option, as in the commands of CMake, `-c <source>`, sometimes followed by options of the source file, and of the `cc` crate,
# `-c <assembler options> <source>`) and the directories of headers (`-I`, `-isystem`, `--sysroot` and so on).
#
# Clang writes the path of the source file, exactly as it is on the command line, into the module as `source_filename`, and
# `-ffile-prefix-map` does not apply to it. With LTO, the module goes into the object file, and the path into the hashes of the
# module and of its internal symbols, and so into the names of the internal symbols that ThinLTO promotes, such as
# `foo.llvm.1234`. CMake gives the compiler absolute paths, so the binary would depend on the directory of the checkout.
#
# The prefix of the relative path, such as `../`, is mapped to nothing with `-ffile-prefix-map`, so the debug info,
# `__FILE__` and `__builtin_FILE` have the same paths, relative to the source directory, as with an absolute path.
#
# CMake runs the commands in the build directory, which is usually inside the source directory (`build`, `ci/tmp/build`).
# The build scripts of Rust crates (the `cc` crate) run in the directory of the crate. For a build directory outside the
# source directory, the command runs unchanged.

source_dir="${BASH_SOURCE[0]%/cmake/relative_source_path.sh}"
physical_source_dir=$(cd "$source_dir" && pwd -P) || exit 1
physical_working_dir=$(pwd -P) || exit 1

case "$physical_working_dir/" in
    "$physical_source_dir/"*) ;;
    *) exec "$@" ;;
esac

# The path from the working directory to the source directory: `../` for every component of the working directory below it.
up=""
rest="${physical_working_dir#"$physical_source_dir"}"
IFS=/ read -r -a components <<< "$rest"
for component in "${components[@]}"
do
    if [ -n "$component" ]
    then
        up+="../"
    fi
done

# The working directory relative to the source directory, such as `build/`, or nothing.
working_dir_in_source="${physical_working_dir#"$physical_source_dir"}"
working_dir_in_source="${working_dir_in_source#/}"
if [ -n "$working_dir_in_source" ]
then
    working_dir_in_source+="/"
fi

# The path relative to the working directory for a path in the source directory, or nothing for another path.
# A path in the working directory (the build directory), such as a generated header, is relative to it without `../`,
# exactly as CMake names it in `build.ninja`: otherwise Ninja would see the header in the dependency file as another file
# than the output of the command that generates it, and would not rebuild the objects after the header changes.
relative_path()
{
    case "$1" in
        "$source_dir") in_source="" ;;
        "$source_dir/"*) in_source="${1#"$source_dir/"}" ;;
        "$physical_source_dir") in_source="" ;;
        "$physical_source_dir/"*) in_source="${1#"$physical_source_dir/"}" ;;
        *) result=""; return ;;
    esac
    if [ -n "$working_dir_in_source" ] && [[ "$in_source/" == "$working_dir_in_source" ]]
    then
        result="."
    elif [ -n "$working_dir_in_source" ] && [[ "$in_source" == "$working_dir_in_source"* ]]
    then
        result="${in_source#"$working_dir_in_source"}"
        result="${result:-.}"
    elif [ -n "$in_source" ]
    then
        result="$up$in_source"
    else
        result="${up:-.}"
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
            # Options with a path as the next argument. The headers found by them have the paths through which they are
            # found, and the paths go into the module too, for example, in the names of the types of lambdas
            # (`(lambda at <path>:<line>:<column>)`).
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

if [ -n "$up" ]
then
    args+=("-ffile-prefix-map=$up=")
fi
exec "${args[@]}"
