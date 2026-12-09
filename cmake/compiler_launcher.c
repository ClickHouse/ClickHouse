/* The compiler launchers `relative_source_path`, `prlimit_generic` and `prlimit_sanitizers` in one small program, built at
 * configure time (see `cmake/compiler_launcher.cmake`). Each does exactly what the script of the same name in `cmake/` (or
 * `cmake/heavy_build_check_scripts/`) does, which stays the reference and is used where this program is not built:
 *
 *     relative_source_path <command>...  : runs the command with relative paths of the source file and of the header
 *                                          directories (see `cmake/relative_source_path.sh` for why and how).
 *     prlimit_generic <command>...       : `prlimit --as=5000000000 --data=10000000000 --cpu=1000 <command>...`
 *     prlimit_sanitizers <command>...    : `prlimit --as=15000000000 --data=20000000000 --cpu=2000 <command>...`
 *
 * The launcher is the name it is run by (the build directory has a link of each name to this program). When the command
 * is another of these launchers in the same directory, it is applied in the same process instead of running it: the two
 * scripts cost two shells (~14 ms of CPU) per compile, this program ~0.3 ms.
 *
 * SOURCE_DIR and LAUNCHER_DIR are given at compile time: the source directory, as CMake names it (the scripts find it from
 * their own path), and the directory of the links.
 */

#define _GNU_SOURCE
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>

#if !defined(SOURCE_DIR) || !defined(LAUNCHER_DIR)
#    error "SOURCE_DIR and LAUNCHER_DIR must be defined"
#endif

static const char * program_name = "compiler_launcher";

static void * xmalloc(size_t size)
{
    void * result = malloc(size);
    if (!result)
    {
        fprintf(stderr, "%s: out of memory\n", program_name);
        exit(1);
    }
    return result;
}

static char * concat3(const char * a, const char * b, const char * c)
{
    size_t la = strlen(a);
    size_t lb = strlen(b);
    size_t lc = strlen(c);
    char * result = xmalloc(la + lb + lc + 1);
    memcpy(result, a, la);
    memcpy(result + la, b, lb);
    memcpy(result + la + lb, c, lc + 1);
    return result;
}

static int starts_with(const char * s, const char * prefix)
{
    return strncmp(s, prefix, strlen(prefix)) == 0;
}

/* The path below the directory if the path is the directory ("") or in it, otherwise NULL (`path_in` of the script). */
static const char * path_in(const char * path, const char * dir)
{
    size_t n = strlen(dir);
    if (strncmp(path, dir, n) != 0)
        return NULL;
    if (path[n] == 0)
        return path + n;
    if (path[n] == '/')
        return path + n + 1;
    return NULL;
}

/* What Bash does with an absolute PWD: removes `.` components, resolves `..` components lexically, and repeated and trailing
 * slashes (a leading `//` stays), and keeps it only if the result exists (`sh_canonpath` with PATH_CHECKDOTDOT and
 * PATH_CHECKEXISTS). */
static char * canonical_path(const char * path)
{
    size_t length = strlen(path);
    char * result = xmalloc(length + 2);
    size_t root = (path[0] == '/' && path[1] == '/' && path[2] != '/') ? 2 : 1;
    memcpy(result, path, root);
    size_t out = root;
    const char * p = path + root;
    while (*p)
    {
        while (*p == '/')
            ++p;
        const char * end = p;
        while (*end && *end != '/')
            ++end;
        size_t n = end - p;
        if (n == 0)
            break;
        if (n == 1 && p[0] == '.')
        {
        }
        else if (n == 2 && p[0] == '.' && p[1] == '.')
        {
            /* The path so far must be a directory. */
            result[out] = 0;
            struct stat st;
            if (out > root && (stat(result, &st) != 0 || !S_ISDIR(st.st_mode)))
            {
                free(result);
                return NULL;
            }
            while (out > root && result[out - 1] != '/')
                --out;
            if (out > root)
                --out;
        }
        else
        {
            if (out > root)
                result[out++] = '/';
            memcpy(result + out, p, n);
            out += n;
        }
        p = end;
    }
    result[out] = 0;
    struct stat st;
    if (stat(result, &st) != 0)
    {
        free(result);
        return NULL;
    }
    return result;
}

static int same_file(const char * a, const char * b)
{
    struct stat sa;
    struct stat sb;
    return stat(a, &sa) == 0 && stat(b, &sb) == 0 && sa.st_dev == sb.st_dev && sa.st_ino == sb.st_ino;
}

enum Mode
{
    MODE_NONE,
    MODE_BUILD,
    MODE_SOURCE
};

struct RelativeState
{
    enum Mode mode;
    const char * prefix;
    const char * source_dir;
    const char * physical_source_dir;
    const char * logical_working_dir;
    const char * physical_working_dir;
    const char * build_dir;
};

/* The path to give to the compiler instead of the argument, or NULL to keep it (`relative_path` of the script). */
static char * relative_path(const struct RelativeState * state, const char * arg)
{
    const char * rest = path_in(arg, state->logical_working_dir);
    if (!rest)
        rest = path_in(arg, state->physical_working_dir);
    if (rest)
        return strdup(*rest ? rest : ".");
    if (state->mode == MODE_SOURCE && state->build_dir && *state->build_dir && path_in(arg, state->build_dir))
        return NULL;
    rest = path_in(arg, state->source_dir);
    if (!rest)
        rest = path_in(arg, state->physical_source_dir);
    if (rest)
    {
        if (*rest)
            return concat3(state->prefix, rest, "");
        return strdup(*state->prefix ? state->prefix : ".");
    }
    return NULL;
}

/* Rewrites the command in place (it has room for one more argument) as `relative_source_path.sh` does. */
static void relative_source_path(char ** command, int * count)
{
    struct RelativeState state;
    memset(&state, 0, sizeof(state));
    state.source_dir = SOURCE_DIR;

    char * physical_source_dir = realpath(SOURCE_DIR, NULL);
    if (!physical_source_dir)
    {
        fprintf(stderr, "%s: %s: %s\n", program_name, SOURCE_DIR, strerror(errno));
        exit(1);
    }
    state.physical_source_dir = physical_source_dir;

    char * physical_working_dir = getcwd(NULL, 0);
    if (!physical_working_dir)
    {
        fprintf(stderr, "%s: getcwd: %s\n", program_name, strerror(errno));
        exit(1);
    }
    state.physical_working_dir = physical_working_dir;

    /* Bash takes PWD from the environment if it is an absolute path of the working directory, otherwise the physical one. */
    state.logical_working_dir = physical_working_dir;
    const char * pwd = getenv("PWD");
    if (pwd && pwd[0] == '/' && same_file(pwd, "."))
    {
        char * canonical = canonical_path(pwd);
        if (canonical)
            state.logical_working_dir = canonical;
    }

    const char * link_name = ".clickhouse-source";
    char * link_path = concat3(physical_working_dir, "/", link_name);
    struct stat st;
    int is_build_dir = 0;
    if (lstat(link_path, &st) == 0 && S_ISLNK(st.st_mode))
    {
        char * target = realpath(link_path, NULL);
        if (target && stat(target, &st) == 0 && S_ISDIR(st.st_mode) && strcmp(target, physical_source_dir) == 0)
            is_build_dir = 1;
        free(target);
    }

    if (is_build_dir)
    {
        state.mode = MODE_BUILD;
        state.prefix = ".clickhouse-source/";
    }
    else
    {
        char * working = concat3(physical_working_dir, "/", "");
        char * source = concat3(physical_source_dir, "/", "");
        int in_source = starts_with(working, source);
        free(working);
        free(source);
        if (!in_source)
            return;
        state.mode = MODE_SOURCE;
        state.build_dir = getenv("CLICKHOUSE_BUILD_DIR");
        /* `../` for every component of the working directory below the source directory. */
        const char * below = physical_working_dir + strlen(physical_source_dir);
        size_t components = 0;
        for (const char * p = below; *p;)
        {
            while (*p == '/')
                ++p;
            if (!*p)
                break;
            ++components;
            while (*p && *p != '/')
                ++p;
        }
        char * prefix = xmalloc(components * 3 + 1);
        for (size_t i = 0; i < components; ++i)
            memcpy(prefix + i * 3, "../", 3);
        prefix[components * 3] = 0;
        state.prefix = prefix;
    }

    static const char * const path_options[] = {"-I", "-isystem", "-iquote", "-idirafter", "-include", "-imacros", "-isysroot", "--sysroot"};
    static const char * const joined_options[] = {"-I/", "-isystem/", "-iquote/", "-idirafter/", "-isysroot/", "--sysroot=/"};

    int rewritten = 0;
    int after_c = 0;
    int source_found = 0;
    int expect_path = 0;
    for (int i = 0; i < *count; ++i)
    {
        const char * arg = command[i];
        char * result = NULL;
        if (expect_path)
        {
            /* The separate value of an option below. */
            expect_path = 0;
            result = relative_path(&state, arg);
            if (result)
            {
                command[i] = result;
                rewritten = 1;
            }
            continue;
        }

        int is_path_option = 0;
        for (size_t j = 0; j < sizeof(path_options) / sizeof(path_options[0]); ++j)
            if (strcmp(arg, path_options[j]) == 0)
                is_path_option = 1;
        if (is_path_option)
        {
            expect_path = 1;
            continue;
        }
        if (strcmp(arg, "-c") == 0)
        {
            after_c = 1;
            continue;
        }
        int is_joined_option = 0;
        for (size_t j = 0; j < sizeof(joined_options) / sizeof(joined_options[0]); ++j)
            if (starts_with(arg, joined_options[j]))
                is_joined_option = 1;
        if (is_joined_option)
        {
            const char * option;
            if (starts_with(arg, "--sysroot="))
                option = "--sysroot=";
            else if (starts_with(arg, "-isystem"))
                option = "-isystem";
            else if (starts_with(arg, "-iquote"))
                option = "-iquote";
            else if (starts_with(arg, "-idirafter"))
                option = "-idirafter";
            else if (starts_with(arg, "-isysroot"))
                option = "-isysroot";
            else
                option = "-I";
            result = relative_path(&state, arg + strlen(option));
            if (result)
            {
                command[i] = concat3(option, result, "");
                rewritten = 1;
            }
            continue;
        }
        if (arg[0] == '-')
            continue;
        /* The source file: the first argument after `-c` that is not an option. */
        if (after_c && !source_found)
        {
            source_found = 1;
            result = relative_path(&state, arg);
            if (result)
            {
                command[i] = result;
                rewritten = 1;
            }
        }
    }

    if (rewritten && *state.prefix)
    {
        command[*count] = concat3("-ffile-prefix-map=", state.prefix, "=");
        ++*count;
        command[*count] = NULL;
    }
}

static void set_limit(int resource, const char * name, rlim_t value)
{
    struct rlimit limit = {value, value};
    if (setrlimit(resource, &limit) != 0)
    {
        fprintf(stderr, "%s: failed to set the %s resource limit: %s\n", program_name, name, strerror(errno));
        exit(1);
    }
}

static int is_launcher_name(const char * name)
{
    return strcmp(name, "relative_source_path") == 0 || strcmp(name, "prlimit_generic") == 0 || strcmp(name, "prlimit_sanitizers") == 0;
}

/* Applies the launcher of this name to the command; returns 0 if there is no such launcher. */
static int apply(const char * name, char ** command, int * count)
{
    if (strcmp(name, "relative_source_path") == 0)
    {
        relative_source_path(command, count);
        return 1;
    }
    if (strcmp(name, "prlimit_generic") == 0)
    {
        set_limit(RLIMIT_AS, "AS", 5000000000ULL);
        set_limit(RLIMIT_DATA, "DATA", 10000000000ULL);
        set_limit(RLIMIT_CPU, "CPU", 1000);
        return 1;
    }
    if (strcmp(name, "prlimit_sanitizers") == 0)
    {
        set_limit(RLIMIT_AS, "AS", 15000000000ULL);
        set_limit(RLIMIT_DATA, "DATA", 20000000000ULL);
        set_limit(RLIMIT_CPU, "CPU", 2000);
        return 1;
    }
    return 0;
}

int main(int argc, char ** argv)
{
    const char * slash = strrchr(argv[0], '/');
    const char * name = slash ? slash + 1 : argv[0];
    program_name = name;

    /* Room for the -ffile-prefix-map of every launcher in the chain. */
    char ** command = xmalloc(sizeof(char *) * (2 * argc + 1));
    int count = argc - 1;
    for (int i = 0; i < count; ++i)
        command[i] = argv[i + 1];
    command[count] = NULL;

    const char * launcher_dir = LAUNCHER_DIR "/";
    while (1)
    {
        if (!apply(name, command, &count))
        {
            fprintf(stderr, "%s: unknown launcher name, must be one of relative_source_path, prlimit_generic, prlimit_sanitizers\n", name);
            return 1;
        }
        if (count == 0)
            return 0;
        /* The next launcher in the chain is applied here. */
        if (starts_with(command[0], launcher_dir) && !strchr(command[0] + strlen(launcher_dir), '/')
            && is_launcher_name(command[0] + strlen(launcher_dir)))
        {
            name = command[0] + strlen(launcher_dir);
            program_name = name;
            ++command;
            --count;
            continue;
        }
        break;
    }

    execvp(command[0], command);
    int error = errno;
    fprintf(stderr, "%s: failed to execute %s: %s\n", program_name, command[0], strerror(error));
    return error == ENOENT ? 127 : 126;
}
