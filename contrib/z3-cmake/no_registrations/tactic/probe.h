#pragma once

/// See no_registrations/README.md.

#include_next "tactic/probe.h"

#undef Z3_ADD_PROBE
#define Z3_ADD_PROBE(TAG, NAME, DESCR, CODE) static_assert(true)
