#pragma once

#include <Core/Streaming/CursorTree.h>

#include <Parsers/IAST_fwd.h>

#include <Common/IntervalKind.h>

#include <chrono>

namespace DB
{

///////////////////////////////////////////////////////////////////////////////////
struct WatermarkSettings
{
    String time_attribute_column;
    ASTPtr expression;
    std::chrono::milliseconds idle_timeout{0};

public:
    [[nodiscard]] std::shared_ptr<WatermarkSettings> clone() const;
    bool operator==(const WatermarkSettings & rhs) const;
};
using WatermarkSettingsPtr = std::shared_ptr<WatermarkSettings>;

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
    WatermarkSettingsPtr watermark;
    WindowSettingsPtr window;

public:
    [[nodiscard]] std::shared_ptr<StreamSettings> clone() const;
    bool operator==(const StreamSettings & rhs) const;
};
using StreamSettingsPtr = std::shared_ptr<StreamSettings>;

}
