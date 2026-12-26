#pragma once

#include <Core/Streaming/CursorTree.h>

#include <Parsers/IAST_fwd.h>

#include <Common/IntervalKind.h>

#include <chrono>

namespace DB
{

///////////////////////////////////////////////////////////////////////////////////
struct TimeAttributeSettings
{
    bool proctime = false;
    String event_time_column{};
    ASTPtr watermark_expression{};
    std::chrono::milliseconds idle_timeout{0};

public:
    [[nodiscard]] std::shared_ptr<TimeAttributeSettings> clone() const;
    bool operator==(const TimeAttributeSettings & rhs) const;
};
using TimeAttributeSettingsPtr = std::shared_ptr<TimeAttributeSettings>;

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
    TimeAttributeSettingsPtr time_attribute;
    WindowSettingsPtr window;

public:
    [[nodiscard]] std::shared_ptr<StreamSettings> clone() const;
    bool operator==(const StreamSettings & rhs) const;
};
using StreamSettingsPtr = std::shared_ptr<StreamSettings>;

}
