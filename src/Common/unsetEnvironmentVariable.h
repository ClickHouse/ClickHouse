#pragma once

#include <cstring>

extern "C" char ** environ;

/// Removes a variable from the environment of the process.
/// `unsetenv` cannot be called instead: it is trapped by base/harmful, and our libc does not have it.
/// Like `unsetenv`, it must not run while another thread reads or changes the environment.
inline void unsetEnvironmentVariable(const char * name)
{
    if (!environ)
        return;

    const size_t name_size = strlen(name);
    char ** to = environ;
    for (char ** from = environ; *from; ++from)
        if (!(0 == strncmp(*from, name, name_size) && (*from)[name_size] == '='))
        {
            *to = *from;
            ++to;
        }
    *to = nullptr;
}
