#pragma once

#include <cstdint>

namespace DB
{

/// What the server does with the global variables that are written only during startup, see `ReadOnlyAfterInit.h`.
/// Controlled by the `global_variables_read_only_after_startup` server setting.
enum class ReadOnlyAfterInitMode : uint8_t
{
    /// The variables stay writable.
    Off,
    /// The variables stay writable; the server compares them with their values at startup and reports
    /// the changed ones in the log. Nothing can terminate the server in this mode.
    Check,
    /// The variables become read-only; a write is allowed and reported in the log.
    Report,
    /// The variables become read-only; a write terminates the server.
    Enforce,
};

}
