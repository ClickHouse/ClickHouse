#pragma once

#include <Core/Streaming/CursorTree.h>

#include <Parsers/IAST_fwd.h>

#include <Common/IntervalKind.h>

#include <chrono>
#include <optional>

namespace DB
{

///////////////////////////////////////////////////////////////////////////////////
struct TimeSettings
{
    bool proctime = false;
    String event_time_column{};
    ASTPtr watermark_expression{};
    std::optional<std::chrono::milliseconds> idle_timeout{};

public:
    [[nodiscard]] std::shared_ptr<TimeSettings> clone() const;
    bool operator==(const TimeSettings & rhs) const;
};
using TimeSettingsPtr = std::shared_ptr<TimeSettings>;

///////////////////////////////////////////////////////////////////////////////////
struct WindowSettings
{
    IntervalKind size_kind = IntervalKind::Kind::Second;
    UInt64 size = 0;

    IntervalKind slide_kind = IntervalKind::Kind::Second;
    UInt64 slide = 0;

public:
    [[nodiscard]] std::shared_ptr<WindowSettings> clone() const;
    bool operator==(const WindowSettings & rhs) const;
};
using WindowSettingsPtr = std::shared_ptr<WindowSettings>;

///////////////////////////////////////////////////////////////////////////////////
struct StreamSettings
{
    bool subscribe_for_updates = true;
    bool unordered = false;
    bool tail = false;
    CursorTreeNodePtr cursor;
    TimeSettingsPtr time;
    WindowSettingsPtr window;

public:
    [[nodiscard]] std::shared_ptr<StreamSettings> clone() const;
    bool operator==(const StreamSettings & rhs) const;
};
using StreamSettingsPtr = std::shared_ptr<StreamSettings>;

///////////////////////////////////////////////////////////////////////////////////
bool isEventTimeStream(const StreamSettings & stream_settings);
bool isProcessingTimeStream(const StreamSettings & stream_settings);

}
