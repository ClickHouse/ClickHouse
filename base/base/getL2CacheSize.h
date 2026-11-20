#pragma once

#include <cstddef>

/// Size in bytes of the current CPU's L2 data or unified cache, or 256 KiB when it cannot be read.
/// Read once and cached.
size_t getL2CacheSize();
