// Cosmopolitan Libc undefines `__linux__` (a program does not know at compile time on which
// operating system it will run), and libc++ chooses its locale backend by the operating system.
// The locale functions of Cosmopolitan are the ones of Linux (`newlocale`, `uselocale`,
// `strtod_l`, ...), so choose that backend.
//
// This header shadows the one of libc++ (its directory precedes the libc++ headers on the include
// path, see contrib/libcxx-cmake/CMakeLists.txt), so that the `llvm-project` submodule stays as is.

#pragma once

#include <locale.h>
#include <wctype.h>

// The only function of that backend that Cosmopolitan does not have. Its character classification
// does not depend on the locale.
static inline int iswctype_l(wint_t c, wctype_t type, locale_t) { return iswctype(c, type); }

#pragma push_macro("__linux__")
#undef __linux__
#define __linux__ 1
#include_next <__locale_dir/locale_base_api.h>
#pragma pop_macro("__linux__")
