#include <Core/Streaming/Settings.h>

#include <Parsers/IAST.h>

namespace DB
{

///////////////////////////////////////////////////////////////////////////////////
WatermarkSettingsPtr WatermarkSettings::clone() const
{
    auto result = std::make_shared<WatermarkSettings>(*this);
    if (result->expression)
        result->expression = result->expression->clone();

    return result;
}

bool WatermarkSettings::operator==(const WatermarkSettings & rhs) const
{
    if (time_attribute_column != rhs.time_attribute_column)
        return false;

    if (idle_timeout != rhs.idle_timeout)
        return false;

    if ((expression == nullptr) != (rhs.expression == nullptr))
        return false;

    return !expression || expression->getTreeHash(/*ignore_aliases=*/false) == rhs.expression->getTreeHash(/*ignore_aliases=*/false);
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

    if (result->watermark)
        result->watermark = result->watermark->clone();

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

    /// Compare watermarks
    {
        if ((watermark == nullptr) != (rhs.watermark == nullptr))
            return false;

        if (watermark)
            if (*watermark != *rhs.watermark)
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
