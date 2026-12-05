#pragma once

#include <string_view>

class DateLUTImpl;

namespace DB
{

/// Temporarily overrides `DateLUT::instance()` on the current thread (implemented in `DateLUT.cpp`)
/// so implicit-timezone `DateTime` / `DateTime64` types reconstructed during localized shard casts
/// resolve under the initiator's effective timezone without altering their implicit type names.
class ScopedDateLUTOverride
{
public:
    explicit ScopedDateLUTOverride(std::string_view time_zone);
    ~ScopedDateLUTOverride();

    ScopedDateLUTOverride(const ScopedDateLUTOverride &) = delete;
    ScopedDateLUTOverride & operator=(const ScopedDateLUTOverride &) = delete;

private:
    const DateLUTImpl * prev_override = nullptr;
};

}
