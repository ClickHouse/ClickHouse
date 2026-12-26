#pragma once

/// See no_registrations/README.md.

#include_next "ast/simplifiers/dependent_expr_state.h"

#undef Z3_ADD_SIMPLIFIER
#define Z3_ADD_SIMPLIFIER(TAG, NAME, DESCR, CODE) static_assert(true)
