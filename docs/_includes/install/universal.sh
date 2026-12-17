:<<"::CMD"
findstr "^" >"%TEMP%\clickhouse-install.cmd" && "%TEMP%\clickhouse-install.cmd" & exit 1
@echo off
rem From here to the line with CMD, it is a batch file for Windows. See the comment below it.
set "SELF=%TEMP%\clickhouse-install.cmd"
set "URL=https://builds.clickhouse.com/master/windows/clickhouse.exe"

rem The architecture of the system. The first variable is set in a 32-bit process on a 64-bit system.
set "ARCH=%PROCESSOR_ARCHITEW6432%"
if not defined ARCH set "ARCH=%PROCESSOR_ARCHITECTURE%"
if /i "%ARCH%"=="ARM64" (
    echo There is no ClickHouse build for ARM64 on Windows. The build for x86-64 will run under emulation.
) else if /i not "%ARCH%"=="AMD64" (
    echo Architecture '%ARCH%' is unsupported on Windows.
    del "%SELF%" & exit 1
)

rem If the name is occupied, pick another one: clickhouse.0.exe, clickhouse.1.exe and so on.
set "FILE="
if not exist clickhouse.exe set "FILE=clickhouse.exe"
for /l %%i in (0,1,999) do if not defined FILE if not exist clickhouse.%%i.exe set "FILE=clickhouse.%%i.exe"
if not defined FILE (
    echo There are too many files named clickhouse.N.exe in the current directory.
    del "%SELF%" & exit 1
)

echo(
echo Will download %URL% into %FILE%
echo(
curl.exe -f "%URL%" -o "%FILE%"
if errorlevel 1 (
    del "%FILE%" 2>nul
    echo(
    echo Cannot download the ClickHouse binary.
    del "%SELF%" & exit 1
)

echo(
echo Successfully downloaded the ClickHouse binary, you can run it as:
echo     .\%FILE%
del "%SELF%" & exit 0
::CMD

# This file is a script for two interpreters at once: the POSIX shell and the Windows command
# interpreter. It is run as
#
#     curl https://clickhouse.com/ | sh
#
# on Linux, macOS and FreeBSD, and in the POSIX shells of Windows (Git Bash, MSYS2, Cygwin), and as
#
#     curl.exe https://clickhouse.com/ | cmd
#
# on Windows itself, where there is no `sh`.
#
# The lines above, up to `::CMD`, are for `cmd`. For the shell, they are a here-document given to
# the `:` command, which does nothing, so they are skipped. For `cmd`, the first line is a label,
# which it ignores. This is why the file cannot begin with `#!`: it would be the first command
# for `cmd`.
#
# `cmd` prints every line that it reads from the pipe, so it is given only one: the second line
# saves the rest of the script into a temporary file with `findstr` and runs it as a batch file,
# which is silent. It also reads the pipe to the end this way, otherwise `curl` would report that
# it cannot write the output. The batch file always ends with `exit`, which ends `cmd` as well,
# so the part for the shell is never interpreted by it. Every such `exit` is in the same line
# with the `del` of the batch file, because the next line could not be read after that.
#
# When changing the batch file: it has the line endings of Unix, so do not use `goto` and
# `call` with labels there, which are not found reliably in such a file. Do not use parentheses
# or the characters `& | < > ^ % !` in the messages.

OS=$(uname -s)
ARCH=$(uname -m)

DIR=
# The suffix of the name of the binary.
EXE=

if [ "${OS}" = "Linux" ]
then
    if [ "${ARCH}" = "x86_64" -o "${ARCH}" = "amd64" ]
    then
        # The default build targets x86-64-v3 which requires AVX2, BMI1, BMI2, FMA, etc.
        # On older hardware, fall back to the compat build (plain x86-64, SSE2 baseline).
        # Check avx2 as a proxy, since every real CPU with AVX2 also has the other v3 features.
        if grep -q avx2 /proc/cpuinfo
        then
            # The `amd64musl` path is kept for release branches built before the switch to the
            # static musl binary, which publish a glibc binary under `amd64`.
            if ldd --version 2>&1 | grep -q musl
            then
                DIR="amd64musl"
            else
                DIR="amd64"
            fi
        else
            DIR="amd64compat"
        fi
    elif [ "${ARCH}" = "aarch64" -o "${ARCH}" = "arm64" ]
    then
        # Dispatch between standard and compatibility builds, see cmake/cpu_features.cmake for details. Unfortunately, (1) the ARM ISA level
        # cannot be read directly, we need to guess from the "features" in /proc/cpuinfo, and (2) the flags in /proc/cpuinfo are named
        # differently than the flags passed to the compiler in cpu_features.cmake.
        HAS_ARMV82=$(grep -m 1 'Features' /proc/cpuinfo | awk '/asimd/ && /sha1/ && /aes/ && /atomics/ && /lrcpc/')
        if [ "${HAS_ARMV82}" ]
        then
            DIR="aarch64"
        else
            DIR="aarch64v80compat"
        fi
    elif [ "${ARCH}" = "powerpc64le" -o "${ARCH}" = "ppc64le" ]
    then
        DIR="powerpc64le"
    elif [ "${ARCH}" = "riscv64" ]
    then
        DIR="riscv64"
    elif [ "${ARCH}" = "s390x" ]
    then
        DIR="s390x"
    fi
elif [ "${OS}" = "FreeBSD" ]
then
    if [ "${ARCH}" = "x86_64" -o "${ARCH}" = "amd64" ]
    then
        DIR="freebsd"
    fi
elif [ "${OS}" = "Darwin" ]
then
    if [ "${ARCH}" = "x86_64" -o "${ARCH}" = "amd64" ]
    then
        DIR="macos"
    elif [ "${ARCH}" = "aarch64" -o "${ARCH}" = "arm64" ]
    then
        DIR="macos-aarch64"
    fi
elif case "${OS}" in MINGW*|MSYS*|CYGWIN*) true ;; *) false ;; esac
then
    # A POSIX shell on Windows: Git Bash, MSYS2 or Cygwin. The binary is a native Windows program.
    if [ "${ARCH}" = "x86_64" -o "${ARCH}" = "amd64" ]
    then
        # The Windows build targets x86-64-v3 as well, and there is no compat build of it.
        # These shells provide /proc/cpuinfo in the format of Linux.
        if [ -r /proc/cpuinfo ] && ! grep -q avx2 /proc/cpuinfo
        then
            echo "The ClickHouse build for Windows requires a CPU with AVX2, which this machine does not have."
            exit 1
        fi
        DIR="windows"
        EXE=".exe"
        # On ARM64, these shells are x86-64 programs themselves, so the architecture is in the name of the system.
        case "${OS}" in
            *ARM64*) echo "There is no ClickHouse build for ARM64 on Windows. The build for x86-64 will run under emulation." ;;
        esac
    fi
fi

if [ -z "${DIR}" ]
then
    echo "Operating system '${OS}' / architecture '${ARCH}' is unsupported."
    exit 1
fi

# Sets `profile` to the startup file that should get the PATH line,
# and `extra_profile` to a second one when a single file cannot cover every shell.
detect_shell_profile() {
    target_os="$1"
    user_shell=""
    if [ -n "${SHELL}" ]; then
        user_shell=$(basename "${SHELL}")
    fi

    profile=""
    extra_profile=""

    case "${user_shell}" in
        zsh)
            # zsh falls back to the home directory only when ZDOTDIR is unset, not when it is empty.
            zsh_dir="${ZDOTDIR-${HOME}}"
            if [ -f "${zsh_dir}/.zshrc" ]; then
                profile="${zsh_dir}/.zshrc"
            elif [ -f "${zsh_dir}/.zprofile" ]; then
                profile="${zsh_dir}/.zprofile"
            else
                profile="${zsh_dir}/.zshrc"
            fi
            ;;
        bash)
            # A login shell reads only the first of these that exists.
            login_profile=""
            for name in .bash_profile .bash_login .profile; do
                if [ -f "${HOME}/${name}" ]; then
                    login_profile="${HOME}/${name}"
                    break
                fi
            done
            if [ "${target_os}" = "Darwin" ]; then
                # Terminals on macOS start login shells.
                profile="${login_profile:-${HOME}/.bash_profile}"
            else
                # Terminals start non-login shells, which read only .bashrc; an ssh login reads it
                # only if the login file sources it.
                profile="${HOME}/.bashrc"
                login_profile="${login_profile:-${HOME}/.profile}"
                if ! grep -E -q '^[^#]*(\.|source)[[:space:]]+[^#]*\.bashrc' "${login_profile}" 2>/dev/null; then
                    extra_profile="${login_profile}"
                fi
            fi
            ;;
        fish)
            profile="${XDG_CONFIG_HOME:-${HOME}/.config}/fish/config.fish"
            ;;
        *)
            if [ -f "${HOME}/.zshrc" ]; then
                profile="${HOME}/.zshrc"
            elif [ -f "${HOME}/.bashrc" ]; then
                profile="${HOME}/.bashrc"
            elif [ -f "${HOME}/.bash_profile" ]; then
                profile="${HOME}/.bash_profile"
            elif [ -f "${HOME}/.profile" ]; then
                profile="${HOME}/.profile"
            else
                if [ "${target_os}" = "Darwin" ]; then
                    profile="${HOME}/.zshrc"
                else
                    profile="${HOME}/.bashrc"
                fi
            fi
            ;;
    esac
}

# Whether the file has a line, not commented out, that puts ~/.local/bin into PATH.
path_in_profile() {
    [ -f "$1" ] && grep -v '^[[:space:]]*#' "$1" | grep -i 'path' \
        | grep -F -q -e "${HOME}/.local/bin" -e '$HOME/.local/bin' -e '${HOME}/.local/bin' -e '~/.local/bin'
}

add_path_to_profile() {
    mkdir -p "$(dirname "$1")"
    if [ -f "$1" ] && [ -n "$(tail -c 1 "$1" 2>/dev/null)" ]; then
        echo "" >> "$1"
    fi
    echo "# Added by ClickHouse installer" >> "$1"
    printf '%s\n' "${path_line}" >> "$1"
}

clickhouse_download_filename_prefix="clickhouse"
clickhouse="${clickhouse_download_filename_prefix}${EXE}"

# If something already exists at this path, pick a non-clashing name (clickhouse.0, clickhouse.1, ...;
# on Windows, clickhouse.0.exe, clickhouse.1.exe, ...).
# Do not prompt interactively here: this script is commonly run as `curl https://clickhouse.com/ | sh`,
# where the script itself is delivered on stdin. A `read` would consume bytes from that same pipe,
# desyncing the shell parser and producing spurious syntax errors.
# Use `-e` together with `-L` so that directories and broken symlinks are also treated as occupied
# (a dangling symlink is invisible to `-e` alone, and `curl -o` would then fail on it).
i=0
while [ -e "$clickhouse" ] || [ -L "$clickhouse" ]
do
    clickhouse="${clickhouse_download_filename_prefix}.${i}${EXE}"
    i=$(($i+1))
done

# The `master` build by default. `CLICKHOUSE_BRANCH=latest` selects the newest release branch,
# any other value names a folder on builds.clickhouse.com, such as `26.10`.
CLICKHOUSE_BRANCH="${CLICKHOUSE_BRANCH:-master}"
if [ "${DIR}" = "windows" ] && [ "${CLICKHOUSE_BRANCH}" != "master" ]
then
    echo "The ClickHouse build for Windows is published for the 'master' branch only, not for '${CLICKHOUSE_BRANCH}'."
    exit 1
fi
if [ "${CLICKHOUSE_BRANCH}" = "latest" ]
then
    CLICKHOUSE_BRANCH=$(curl -fsSL https://clickhouse.com/data/version_date.tsv | sed -n 's/^v\([0-9]*\.[0-9]*\)\..*/\1/p' | sort -uV | tail -n 1)
    [ -n "${CLICKHOUSE_BRANCH}" ] || { echo "Cannot find the latest release branch in version_date.tsv."; exit 1; }
fi

URL="https://builds.clickhouse.com/${CLICKHOUSE_BRANCH}/${DIR}/clickhouse${EXE}"
echo
echo "Will download ${URL} into ${clickhouse}"
echo
# With `-f`, an error response of the server is an error instead of being saved as the binary.
curl -f "${URL}" -o "${clickhouse}" && chmod a+x "${clickhouse}" || exit 1

# Highlight the commands with increased intensity when the output is a terminal,
# in the same style as `clickhouse install` does.
if [ -t 1 ]
then
    HILITE="$(printf '\033[1m')"
    END_HILITE="$(printf '\033[0m')"
else
    HILITE=""
    END_HILITE=""
fi

echo
echo "Successfully downloaded the ClickHouse binary, you can run it as:
    ${HILITE}./${clickhouse}${END_HILITE}"

# There is no `install` command in the build for Windows.
if [ "${DIR}" != "windows" ]
then
    echo
    echo "You can also install it:
${HILITE}sudo ./${clickhouse} install${END_HILITE}"
fi

# Also install clickhousectl, the CLI for ClickHouse local and Cloud.
# Set CLICKHOUSE_ONLY=1 to skip.
if [ -z "${CLICKHOUSE_ONLY}" ]
then
    chctl_target=
    if [ "${OS}" = "Linux" ]
    then
        if [ "${ARCH}" = "x86_64" -o "${ARCH}" = "amd64" ]
        then
            chctl_target="x86_64-unknown-linux-musl"
        elif [ "${ARCH}" = "aarch64" -o "${ARCH}" = "arm64" ]
        then
            chctl_target="aarch64-unknown-linux-musl"
        fi
    elif [ "${OS}" = "Darwin" ]
    then
        if [ "${ARCH}" = "x86_64" -o "${ARCH}" = "amd64" ]
        then
            chctl_target="x86_64-apple-darwin"
        elif [ "${ARCH}" = "aarch64" -o "${ARCH}" = "arm64" ]
        then
            chctl_target="aarch64-apple-darwin"
        fi
    fi

    if [ -n "${chctl_target}" ]
    then
        echo
        echo "Fetching the latest clickhousectl release..."
        chctl_tag=$(curl -fsSL "https://api.github.com/repos/ClickHouse/clickhousectl/releases/latest" \
            | grep '"tag_name"' | sed -E 's/.*"tag_name": *"([^"]+)".*/\1/')

        if [ -n "${chctl_tag}" ]
        then
            chctl_install_dir="${HOME}/.local/bin"
            chctl_archive="clickhousectl-${chctl_target}-${chctl_tag}.tar.gz"
            chctl_url="https://builds.clickhouse.com/clickhousectl/${chctl_archive}"
            echo "Will download ${chctl_url} into ${chctl_install_dir}/clickhousectl"
            chctl_tmp=$(mktemp -d)
            if mkdir -p "${chctl_install_dir}" \
                && curl -fsSL "${chctl_url}" -o "${chctl_tmp}/${chctl_archive}" \
                && tar -xzf "${chctl_tmp}/${chctl_archive}" -C "${chctl_tmp}" \
                && mv -f "${chctl_tmp}/clickhousectl-${chctl_target}-${chctl_tag}/clickhousectl" "${chctl_install_dir}/clickhousectl"
            then
                chmod a+x "${chctl_install_dir}/clickhousectl"
                ln -sf "${chctl_install_dir}/clickhousectl" "${chctl_install_dir}/chctl"
                echo
                echo "Successfully installed clickhousectl to ${chctl_install_dir}/clickhousectl"
                echo "Created alias: chctl -> clickhousectl"
                case ":$PATH:" in
                    *":${chctl_install_dir}:"*) ;;
                    *)
                        detect_shell_profile "${OS}"
                        profile_file="${profile}"
                        # Keep only the files that still need the line.
                        if [ -n "${extra_profile}" ] && path_in_profile "${extra_profile}"; then
                            extra_profile=""
                        fi
                        if [ -n "${extra_profile}" ] && path_in_profile "${profile_file}"; then
                            profile_file="${extra_profile}"
                            extra_profile=""
                        fi
                        pretty_profile="~/${profile_file#"${HOME}/"}"
                        if [ "${pretty_profile}" = "~/${profile_file}" ]; then
                            pretty_profile="${profile_file}"
                        fi
                        pretty_profiles="${pretty_profile}"
                        if [ -n "${extra_profile}" ]; then
                            pretty_profiles="${pretty_profile} and ~/${extra_profile#"${HOME}/"}"
                        fi

                        # The line refers to $HOME literally, so a home path with special characters is not expanded again.
                        case "${user_shell}" in
                            fish) path_line='set -gx PATH "$HOME/.local/bin" $PATH' ;;
                            *) path_line='export PATH="$HOME/.local/bin:$PATH"' ;;
                        esac

                        in_profile=0
                        if path_in_profile "${profile_file}"; then
                            in_profile=1
                        fi

                        if [ "${in_profile}" = "1" ]; then
                            echo
                            echo "NOTE: ${chctl_install_dir} is not in your current PATH, but it is configured in ${pretty_profile}."
                            echo "Restart your terminal session or run:"
                            echo
                            echo "  source ${pretty_profile}"
                        else
                            asked=0
                            if [ -z "${NONINTERACTIVE}" ] && ( : < /dev/tty ) 2>/dev/null; then
                                echo
                                printf "Do you want to add '%s' to PATH in %s? [Y/n] " "${chctl_install_dir}" "${pretty_profiles}" > /dev/tty
                                if read -r reply < /dev/tty 2>/dev/null; then
                                    asked=1
                                    case "${reply}" in
                                        [yY]*|"")
                                            add_path_to_profile "${profile_file}"
                                            if [ -n "${extra_profile}" ]; then
                                                add_path_to_profile "${extra_profile}"
                                            fi
                                            echo "Added ${path_line} to ${pretty_profiles}"
                                            echo "Run 'source ${pretty_profile}' or restart your shell to update PATH."
                                            ;;
                                        *)
                                            echo "Skipped updating ${pretty_profiles}."
                                            echo "You can manually add it by running:"
                                            echo
                                            echo "  ${path_line}"
                                            ;;
                                    esac
                                fi
                            fi

                            if [ "${asked}" = "0" ]; then
                                echo
                                echo "NOTE: ${chctl_install_dir} is not in your PATH."
                                echo "Add it by running:"
                                echo
                                echo "  ${path_line}"
                                echo
                                echo "You may want to add that line to your shell profile (${pretty_profiles})."
                            fi
                        fi
                        ;;
                esac
            else
                echo "Warning: failed to download clickhousectl. Continuing."
            fi
            rm -rf "${chctl_tmp}"
        else
            echo "Warning: could not determine the latest clickhousectl release. Continuing."
        fi
    fi
fi
