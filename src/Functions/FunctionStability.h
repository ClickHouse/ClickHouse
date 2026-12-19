#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <string_view>


namespace DB
{

class ActionsDAG;

/** Tells if a function returns the same result for the same arguments not only within a query or on one server,
  * but on any server, with any configuration and in any release.
  *
  * This is a stronger property than `isDeterministic`. For example, `toStartOfDay` of a `DateTime` is deterministic,
  * but its result depends on the time zone, and the rules of a time zone are updated from release to release.
  *
  * It matters for expressions whose results are stored together with the data and are expected to be reproduced
  * later: the partition key, the sorting key and the skip indices of a table. If such an expression starts to return
  * another result, the data that is already written no longer matches it: the parts are not sorted by the new values,
  * a partition holds rows that now belong to another one, and an index describes values that are no longer computed.
  *
  * The values are flags: a result can depend on several things at once, such as a text of a point in time, which depends
  * on the default time zone and on the settings that format it. The stability of an expression is the union of the flags
  * of its functions (see `operator|`). The flags are ordered from the least to the most severe dependency, which
  * `getFunctionStabilityDependency` describes.
  */
enum class FunctionStability : uint8_t
{
    /// The result depends only on the values of the arguments.
    Stable = 0,

    /// The result depends on the rules of an explicitly specified time zone other than UTC: its offsets and transitions.
    /// The time zone database is embedded into the binary and is updated in new releases.
    /// Example: `toStartOfDay(t)` where `t` is `DateTime('Europe/Amsterdam')`.
    DependsOnTimeZoneRules = 1,

    /// The result depends on the default time zone, which is taken from the server configuration (`timezone`)
    /// or from the `session_timezone` setting, and, unless it is UTC, on its rules as well.
    /// Example: `toStartOfDay(t)` where `t` is `DateTime` without a time zone.
    DependsOnDefaultTimeZone = 2,

    /// The result depends on the server configuration or on the settings of a query, other than the time zone.
    DependsOnConfiguration = 4,

    /// The result depends on the version of the server: the function is a heuristic or uses embedded data,
    /// and it is expected to be changed in new releases.
    /// Example: `removeGarbageParametersFromURL`.
    DependsOnVersion = 8,

    /// The result depends on an object that is defined by a user and can be replaced or reloaded at any time:
    /// an executable or WebAssembly user-defined function, a dictionary, a table of the `Join` engine.
    DependsOnUserDefinedObject = 16,
};

/// The union of the dependencies. A combination of flags is a valid value of the enum, although it is not one of its
/// enumerators, which the static analyzer does not know.
constexpr FunctionStability operator|(FunctionStability lhs, FunctionStability rhs)
{
    return static_cast<FunctionStability>(static_cast<uint8_t>(lhs) | static_cast<uint8_t>(rhs)); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
}

constexpr FunctionStability & operator|=(FunctionStability & lhs, FunctionStability rhs)
{
    lhs = lhs | rhs;
    return lhs;
}

/// The intersection of the dependencies.
constexpr FunctionStability operator&(FunctionStability lhs, FunctionStability rhs)
{
    return static_cast<FunctionStability>(static_cast<uint8_t>(lhs) & static_cast<uint8_t>(rhs)); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
}

/// The flags are not ordered: combine them with `operator|` instead of `std::max`.
bool operator<(FunctionStability, FunctionStability) = delete;
bool operator>(FunctionStability, FunctionStability) = delete;
bool operator<=(FunctionStability, FunctionStability) = delete;
bool operator>=(FunctionStability, FunctionStability) = delete;

/// The dependencies on a time zone: `DependsOnTimeZoneRules` and `DependsOnDefaultTimeZone`.
constexpr FunctionStability time_zone_dependencies = FunctionStability::DependsOnTimeZoneRules | FunctionStability::DependsOnDefaultTimeZone;

/// Whether the stability has `DependsOnTimeZoneRules` or `DependsOnDefaultTimeZone`.
bool isTimeZoneDependent(FunctionStability stability);

/// The stability without the dependencies on a time zone.
FunctionStability withoutTimeZoneDependencies(FunctionStability stability);

/// For messages: what the result of a function with this stability depends on. For several dependencies,
/// the most severe one.
std::string_view getFunctionStabilityDependency(FunctionStability stability);

struct UnstableFunction
{
    String name;
    FunctionStability stability = FunctionStability::Stable;

    bool operator==(const UnstableFunction &) const = default;
};

using UnstableFunctions = VectorWithMemoryTracking<UnstableFunction>;

/// The functions of an expression that are not `Stable`, with the stability that each of them has for its arguments
/// in this expression. Every pair of a name and a stability is listed once. The bodies of lambdas are covered too,
/// including the lambdas that constant folding turned into constant columns.
UnstableFunctions collectUnstableFunctions(const ActionsDAG & actions_dag);

/// The stability of an expression: the union of the stabilities of its functions.
FunctionStability getExpressionStability(const ActionsDAG & actions_dag);

}
