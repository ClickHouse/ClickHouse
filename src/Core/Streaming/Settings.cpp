#include <Core/Streaming/Settings.h>

#include <Parsers/IAST.h>

namespace DB
{

///////////////////////////////////////////////////////////////////////////////////
TimeAttributeSettingsPtr TimeAttributeSettings::clone() const
{
    auto result = std::make_shared<TimeAttributeSettings>(*this);
    if (result->watermark_expression)
        result->watermark_expression = result->watermark_expression->clone();

    return result;
}

bool TimeAttributeSettings::operator==(const TimeAttributeSettings & rhs) const
{
    if (proctime != rhs.proctime)
        return false;

    if (event_time_column != rhs.event_time_column)
        return false;

    if (idle_timeout != rhs.idle_timeout)
        return false;

    if ((watermark_expression == nullptr) != (rhs.watermark_expression == nullptr))
        return false;

    return !watermark_expression || watermark_expression->getTreeHash(/*ignore_aliases=*/false) == rhs.watermark_expression->getTreeHash(/*ignore_aliases=*/false);
}

///////////////////////////////////////////////////////////////////////////////////
WindowSettingsPtr WindowSettings::clone() const
{
    return std::make_shared<WindowSettings>(*this);
}

bool WindowSettings::operator==(const WindowSettings & rhs) const
{
    return size_kind == rhs.size_kind && size == rhs.size && slide_kind == rhs.slide_kind && slide == rhs.slide;
}

///////////////////////////////////////////////////////////////////////////////////
StreamSettingsPtr StreamSettings::clone() const
{
    auto result = std::make_shared<StreamSettings>(*this);

    if (result->cursor)
        result->cursor = result->cursor->clone();

    if (result->time_attribute)
        result->time_attribute = result->time_attribute->clone();

    if (result->window)
        result->window = result->window->clone();

    return result;
}

bool StreamSettings::operator==(const StreamSettings & rhs) const
{
    if (subscribe_for_updates != rhs.subscribe_for_updates)
        return false;

    if (unordered != rhs.unordered)
        return false;

    if (tail != rhs.tail)
        return false;

    /// Compare cursors
    {
        if ((cursor == nullptr) != (rhs.cursor == nullptr))
            return false;

        if (cursor)
            if (cursorTreeToMap(cursor) != cursorTreeToMap(rhs.cursor))
                return false;
    }

    /// Compare time attributes
    {
        if ((time_attribute == nullptr) != (rhs.time_attribute == nullptr))
            return false;

        if (time_attribute)
            if (*time_attribute != *rhs.time_attribute)
                return false;
    }

    /// Compare windows
    {
        if ((window == nullptr) != (rhs.window == nullptr))
            return false;

        if (window)
            if (*window != *rhs.window)
                return false;
    }

    return true;
}

}
