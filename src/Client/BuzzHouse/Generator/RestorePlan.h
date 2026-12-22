#pragma once

#include <cstdint>
#include <optional>
#include <ostream>
#include <string>

namespace BuzzHouse
{

/// Emit a deterministic, unacknowledged companion workload for an external restore
/// checker. The checker records actual request/acknowledgement times and backup
/// IDs. A generated plan alone is never evidence that a write committed.
inline void writeRestorePlan(std::ostream & out, uint64_t seed)
{
    using Value = std::optional<int64_t>;
    auto nullable = [](Value value) { return value ? std::to_string(*value) : "null"; };
    uint64_t id = 0;
    auto operation = [&](uint32_t epoch, int64_t key, const char * kind, Value before, Value after, bool deleted = false)
    {
        if (id)
            out << ',';
        ++id;
        out << R"({"id":)" << id << R"(,"epoch":)" << epoch << R"(,"schema":1,"kind":")" << kind << R"(","key":)" << key
            << R"(,"old":)" << nullable(before) << R"(,"new":)" << nullable(after) << R"(,"deleted":)" << (deleted ? "true" : "false") << '}';
    };

    const auto value = static_cast<int64_t>(seed % 1000000) + 1;
    const auto duplicates = 2 + seed % 4;
    out << R"({"seed":)" << seed << R"(,"protected_through":3,"operations":[)";
    operation(1, 1, "insert", {}, value);
    for (uint64_t i = 0; i < duplicates; ++i)
        operation(1, 2, "insert", {}, {});
    operation(1, 3, "insert", {}, -value);
    operation(1, 1, "update", value, value + 1);
    operation(1, 3, "delete", -value, {}, true);
    /// During the snapshot only write outside the frozen range.
    operation(2, 4, "insert", {}, value);
    /// Make the next write overwrite the updated value. Checking only at
    /// the end would hide a stale restore.
    operation(3, 1, "update", value + 1, value + 2);
    out << "]}\n";
}

}
