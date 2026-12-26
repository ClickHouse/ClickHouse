#pragma once

/// See no_registrations/README.md.

#include_next "tactic/tactic.h"

#undef Z3_ADD_TACTIC
#define Z3_ADD_TACTIC(TAG, NAME, DESCR, CODE) static_assert(true)
