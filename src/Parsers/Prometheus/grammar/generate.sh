#!/usr/bin/env bash

# Generates the C++ header and source files of the PromQL parser in the folder "generated" next to the grammar,
# from the grammar files PromQLParser.g4 and PromQLLexer.g4. Run it after changing the grammar; see --help.

set -euo pipefail

# The file in which the ANTLR runtime keeps its version, inside the ClickHouse source directory.
# The files are generated with that version of ANTLR, because the generated code must match the runtime.
# Without a version the tool asks an outside service for the latest one: the generated files then change
# with every new release, and the script fails when that service does not answer.
RUNTIME_VERSION_FILE="contrib/antlr4-cpp-runtime/runtime/Cpp/VERSION"

# The folder of the grammar inside the ClickHouse source directory.
GRAMMAR_SUBDIR="src/Parsers/Prometheus/grammar"

# The files ANTLR must produce. The existing files are replaced only when all of them were generated.
EXPECTED_FILES=(
    PromQLLexer.cpp PromQLLexer.h
    PromQLParser.cpp PromQLParser.h
    PromQLParserBaseListener.cpp PromQLParserBaseListener.h
    PromQLParserBaseVisitor.cpp PromQLParserBaseVisitor.h
    PromQLParserListener.cpp PromQLParserListener.h
    PromQLParserVisitor.cpp PromQLParserVisitor.h
)

NOTHING_CHANGED="The existing generated files were not changed."

# Set by parse_arguments.
SOURCE_DIR="${PWD}"

# Set by parse_arguments if the option is given, otherwise by resolve_antlr_version.
# The variable ANTLR4_TOOLS_ANTLR_VERSION of the environment is not used: one left in a shell profile
# would silently generate files that do not match the runtime.
ANTLR_VERSION=""

# Set by find_grammar.
GRAMMAR_DIR=""
GENERATED_DIR=""

# Temporary directories, set by create_temporary_dirs and replace_generated_files, removed by cleanup.
TOOLS_DIR=""
NEW_DIR=""
OLD_DIR=""

usage()
{
    cat <<EOF
Usage: generate.sh [--source-dir DIR] [--antlr VERSION]

Generates the C++ sources of the PromQL parser from PromQLParser.g4 and PromQLLexer.g4
into DIR/${GRAMMAR_SUBDIR}/generated.

Options:
  --source-dir DIR   The ClickHouse source directory. Default: the current directory.
  --antlr VERSION    The version of ANTLR to generate with. Default: the version of the runtime,
                     read from DIR/${RUNTIME_VERSION_FILE}.
                     The generated code must match the runtime, so another version is rarely right.
                     The environment variable ANTLR4_TOOLS_ANTLR_VERSION is ignored.
  -h, --help         Show this help.

Requires python3 with the modules venv and ensurepip, and network access: the ANTLR tool is installed
with pip into a temporary environment. The tool downloads the ANTLR jar from Maven Central into ~/.m2 and,
if there is no Java, a Java runtime into ~/.jre (it asks before installing Java, so that run needs a terminal).

The existing generated files are replaced only after the generation succeeded.
If anything fails, no file is changed or deleted.
EOF
}

# Prints the message and stops. Every further argument is printed on a line of its own.
fail()
{
    local line
    for line in "$@"
    do
        echo "FAILED: ${line}" >&2
    done
    exit 1
}

progress()
{
    echo "$*..."
}

parse_arguments()
{
    while [[ $# -gt 0 ]]
    do
        case "$1" in
            -h|--help)
                usage
                exit 0
                ;;
            --source-dir)
                [[ $# -ge 2 ]] || fail "--source-dir needs a directory. See --help."
                SOURCE_DIR="$2"
                shift 2
                ;;
            --antlr)
                [[ $# -ge 2 ]] || fail "--antlr needs a version. See --help."
                ANTLR_VERSION="$2"
                shift 2
                ;;
            *)
                fail "Unknown argument '$1'. See --help."
                ;;
        esac
    done
}

# Finds the grammar in the ClickHouse source directory.
find_grammar()
{
    [[ -d "${SOURCE_DIR}" ]] \
        || fail "'${SOURCE_DIR}' is not a directory. Set the ClickHouse source directory with --source-dir DIR."
    # An absolute path: ANTLR runs from another directory.
    SOURCE_DIR=$(cd "${SOURCE_DIR}" && pwd)

    GRAMMAR_DIR="${SOURCE_DIR}/${GRAMMAR_SUBDIR}"
    GENERATED_DIR="${GRAMMAR_DIR}/generated"

    local grammar_file
    for grammar_file in "${GRAMMAR_DIR}/PromQLParser.g4" "${GRAMMAR_DIR}/PromQLLexer.g4"
    do
        [[ -f "${grammar_file}" ]] \
            || fail "Cannot find ${grammar_file}." "Run the script from the ClickHouse source directory, or set it with --source-dir DIR."
    done
}

# Chooses the version of ANTLR: the option, otherwise the version of the runtime.
resolve_antlr_version()
{
    local runtime_version_path="${SOURCE_DIR}/${RUNTIME_VERSION_FILE}"
    local runtime_version=""
    if [[ -f "${runtime_version_path}" ]]
    then
        runtime_version=$(tr -d '[:space:]' < "${runtime_version_path}")
    fi

    if [[ -z "${ANTLR_VERSION}" ]]
    then
        ANTLR_VERSION="${runtime_version}"
    fi

    [[ -n "${ANTLR_VERSION}" ]] \
        || fail "Cannot read the version of ANTLR from ${runtime_version_path}." "Check out the submodule contrib/antlr4-cpp-runtime, or set the version with --antlr VERSION."
    [[ "${ANTLR_VERSION}" =~ ^[0-9]+\.[0-9]+(\.[0-9]+)?$ ]] \
        || fail "'${ANTLR_VERSION}' is not a version of ANTLR. Expected two or three numbers, like 4.13.2."

    if [[ -n "${runtime_version}" && "${ANTLR_VERSION}" != "${runtime_version}" ]]
    then
        echo "WARNING: generating with ANTLR ${ANTLR_VERSION}, but the runtime in contrib/antlr4-cpp-runtime is ${runtime_version}." >&2
    fi
}

# pip3 comes from the virtual environment, which needs the modules venv and ensurepip.
check_required_tools()
{
    command -v python3 > /dev/null \
        || fail "python3 is required and was not found."
    python3 -c "import venv, ensurepip" 2> /dev/null \
        || fail "The Python modules venv and ensurepip are required to get pip3 (on Debian and Ubuntu: the package python3-venv)."
}

# Everything is made in temporary directories. The new files are generated next to the folder "generated",
# so they can replace it with a rename.
create_temporary_dirs()
{
    TOOLS_DIR=$(mktemp -d) \
        || fail "Cannot create a temporary directory." "${NOTHING_CHANGED}"
    NEW_DIR=$(mktemp -d "${GRAMMAR_DIR}/generated.new.XXXXXX") \
        || fail "Cannot create a temporary directory in ${GRAMMAR_DIR}." "${NOTHING_CHANGED}"
    chmod 755 "${NEW_DIR}" \
        || fail "Cannot set the permissions of ${NEW_DIR}." "${NOTHING_CHANGED}"
}

# Runs when the script ends, however it ends. If the script stopped while it was replacing the folder "generated",
# the old folder is put back first. Then the temporary directories are removed.
cleanup()
{
    if [[ -n "${OLD_DIR}" && -d "${OLD_DIR}/generated" && ! -e "${GENERATED_DIR}" ]]
    then
        if ! mv "${OLD_DIR}/generated" "${GENERATED_DIR}"
        then
            echo "FAILED: Cannot put the old files back. They are kept in ${OLD_DIR}/generated." >&2
            OLD_DIR=""
        fi
    fi

    local temporary_dir
    for temporary_dir in "${TOOLS_DIR}" "${NEW_DIR}" "${OLD_DIR}"
    do
        if [[ -n "${temporary_dir}" ]]
        then
            rm -rf "${temporary_dir}"
        fi
    done
}

# Creates a Python virtual environment and installs the ANTLR4 tool into it.
install_antlr_tool()
{
    progress "Installing the ANTLR tool into a temporary Python environment"
    python3 -m venv "${TOOLS_DIR}" \
        || fail "Cannot create a Python virtual environment." "${NOTHING_CHANGED}"
    [[ -x "${TOOLS_DIR}/bin/pip3" ]] \
        || fail "pip3 is required and is missing in the Python virtual environment." "${NOTHING_CHANGED}"
    "${TOOLS_DIR}/bin/pip3" install --quiet antlr4-tools \
        || fail "Cannot install antlr4-tools with pip3: it needs access to PyPI." "${NOTHING_CHANGED}"
}

# Uses the ANTLR tool to generate the header and source files into the temporary directory.
generate_files()
{
    progress "Generating with ANTLR ${ANTLR_VERSION} from ${GRAMMAR_DIR}"
    export ANTLR4_TOOLS_ANTLR_VERSION="${ANTLR_VERSION}"
    (cd "${GRAMMAR_DIR}" && "${TOOLS_DIR}/bin/antlr4" -o "${NEW_DIR}/antlr4_grammars" -Dlanguage=Cpp -visitor PromQLParser.g4 PromQLLexer.g4 -package antlr4_grammars) \
        || fail "ANTLR ${ANTLR_VERSION} failed." \
                "If the grammar is right, check that this version exists and that Maven Central can be reached: the ANTLR jar is downloaded from there." \
                "If there is no Java, the tool asks to install it: that needs a terminal." \
                "${NOTHING_CHANGED}"

    local expected_file
    for expected_file in "${EXPECTED_FILES[@]}"
    do
        [[ -s "${NEW_DIR}/antlr4_grammars/${expected_file}" ]] \
            || fail "ANTLR ${ANTLR_VERSION} did not generate ${expected_file}." "${NOTHING_CHANGED}"
    done
}

# Replaces the folder "generated" with the new one. The old one is kept until the new one is in place:
# if the script stops in between, cleanup puts it back.
replace_generated_files()
{
    progress "Replacing the files in ${GENERATED_DIR}"
    if [[ -e "${GENERATED_DIR}" ]]
    then
        OLD_DIR=$(mktemp -d "${GRAMMAR_DIR}/generated.old.XXXXXX") \
            || fail "Cannot create a temporary directory in ${GRAMMAR_DIR}." "${NOTHING_CHANGED}"
        mv "${GENERATED_DIR}" "${OLD_DIR}/generated" \
            || fail "Cannot move ${GENERATED_DIR} away." "${NOTHING_CHANGED}"
    fi
    mv "${NEW_DIR}" "${GENERATED_DIR}" \
        || fail "Cannot put the new files into ${GENERATED_DIR}." "${NOTHING_CHANGED}"
}

main()
{
    parse_arguments "$@"
    progress "Checking the source directory and the required tools"
    find_grammar
    resolve_antlr_version
    check_required_tools

    trap cleanup EXIT
    create_temporary_dirs
    install_antlr_tool
    generate_files
    replace_generated_files

    echo "Done: generated with ANTLR ${ANTLR_VERSION}."
}

main "$@"
