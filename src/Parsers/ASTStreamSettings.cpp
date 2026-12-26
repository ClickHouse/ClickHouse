#include <Parsers/ASTStreamSettings.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>

#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>

#include <Core/Streaming/CursorTree.h>

#include <Common/quoteString.h>
#include <Common/SipHash.h>

#include <base/EnumReflection.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

void formatCursorTree(WriteBuffer & wb, const CursorTreeNode * node)
{
    wb << '{';

    bool first = true;
    for (const auto & [k, v] : *node)
    {
        if (!first)
            wb << ", ";
        first = false;

        wb << quoteString(k) << ": ";

        if (std::holds_alternative<Int64>(v))
            wb << std::get<Int64>(v);
        else
            formatCursorTree(wb, std::get<CursorTreeNodePtr>(v).get());
    }

    wb << '}';
}

void updateCursorTreeHash(SipHash & hash_state, const CursorTreeNode & node)
{
    for (const auto & [key, value] : node)
    {
        hash_state.update(key.size());
        hash_state.update(key);
        if (const auto * number = std::get_if<Int64>(&value))
        {
            hash_state.update(static_cast<UInt8>(0));
            hash_state.update(*number);
        }
        else
        {
            hash_state.update(static_cast<UInt8>(1));
            updateCursorTreeHash(hash_state, *std::get<CursorTreeNodePtr>(value));
        }
    }
    /// Delimit the node, otherwise a nested subtree and its flattened-out sibling entries hash equally.
    hash_state.update(static_cast<UInt8>(2));
}

void formatTimeAttribute(
    WriteBuffer & wb,
    const TimeAttributeSettings & node,
    const IAST::FormatSettings & format_settings,
    IAST::FormatState & state,
    IAST::FormatStateStacked frame)
{
    if (node.proctime)
    {
        wb << "PROCTIME";
    }
    else
    {
        wb << "WATERMARK FOR " << backQuoteIfNeed(node.column) << " AS ";
        node.watermark_expression->format(wb, format_settings, state, std::move(frame));
    }

    if (node.idle_timeout.count() > 0)
        wb << " IDLE TIMEOUT INTERVAL " << static_cast<Int64>(node.idle_timeout.count()) << " MILLISECOND";
}

void formatWindow(WriteBuffer & wb, const WindowSettings & node)
{
    if (node.size == node.slide && node.size_kind == node.slide_kind)
        wb << "TUMBLE INTERVAL " << node.size << ' ' << node.size_kind.toKeyword();
    else
        wb << "HOP INTERVAL " << node.size << ' ' << node.size_kind.toKeyword() << " "
           << "EVERY INTERVAL " << node.slide << ' ' << node.slide_kind.toKeyword();
}

}

ASTPtr ASTStreamSettings::clone() const
{
    auto cloned_stream_settings = make_intrusive<ASTStreamSettings>();

    cloned_stream_settings->setSubscribeForUpdates(subscribe_for_updates);
    cloned_stream_settings->setUnordered(unordered);
    cloned_stream_settings->setTail(tail);
    if (cursor)
        cloned_stream_settings->setCursor(cursor->clone());
    if (time_attribute)
        cloned_stream_settings->setTimeAttribute(time_attribute->clone());
    if (window)
        cloned_stream_settings->setWindow(window->clone());

    return cloned_stream_settings;
}

void ASTStreamSettings::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    hash_state.update(subscribe_for_updates);
    hash_state.update(unordered);
    hash_state.update(tail);
    hash_state.update(cursor != nullptr);
    if (cursor)
        updateCursorTreeHash(hash_state, *cursor);
    hash_state.update(time_attribute != nullptr);
    if (time_attribute)
    {
        hash_state.update(time_attribute->proctime);
        hash_state.update(time_attribute->event_time_column.size());
        hash_state.update(time_attribute->event_time_column);
        hash_state.update(time_attribute->idle_timeout.count());
    }
    hash_state.update(window != nullptr);
    if (window)
    {
        hash_state.update(window->size_kind.toBinary());
        hash_state.update(window->size);
        hash_state.update(window->slide_kind.toBinary());
        hash_state.update(window->slide);
    }
    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
}

bool ASTStreamSettings::hasTweaks() const
{
    return !subscribe_for_updates || unordered || tail || cursor != nullptr || time_attribute != nullptr || window != nullptr;
}

void ASTStreamSettings::setSubscribeForUpdates(bool subscribe_for_updates_)
{
    subscribe_for_updates = subscribe_for_updates_;
}

void ASTStreamSettings::setUnordered(bool unordered_)
{
    unordered = unordered_;
}

void ASTStreamSettings::setTail(bool tail_)
{
    tail = tail_;
}

void ASTStreamSettings::setCursor(CursorTreeNodePtr cursor_)
{
    cursor = std::move(cursor_);
}

void ASTStreamSettings::setTimeAttribute(TimeAttributeSettingsPtr time_attribute_)
{
    time_attribute = std::move(time_attribute_);
    if (time_attribute->watermark_expression)
        children.push_back(time_attribute->watermark_expression);
}

void ASTStreamSettings::setWindow(WindowSettingsPtr window_)
{
    window = std::move(window_);
}

void ASTStreamSettings::formatImpl(WriteBuffer & ostr, const FormatSettings & format_settings, FormatState & state, FormatStateStacked frame) const
{
    bool need_space = false;

    if (!subscribe_for_updates)
    {
        ostr << "BOUNDED";
        need_space = true;
    }

    if (unordered)
    {
        if (need_space)
            ostr << ' ';
        ostr << "UNORDERED";
        need_space = true;
    }

    if (cursor)
    {
        if (need_space)
            ostr << ' ';
        ostr << "CURSOR ";
        formatCursorTree(ostr, cursor.get());
        need_space = true;
    }

    if (tail)
    {
        if (need_space)
            ostr << ' ';
        ostr << "TAIL";
        need_space = true;
    }

    if (time_attribute)
    {
        if (need_space)
            ostr << ' ';
        formatTimeAttribute(ostr, *time_attribute, format_settings, state, frame);
        need_space = true;
    }

    if (window)
    {
        if (need_space)
            ostr << ' ';
        formatWindow(ostr, *window);
    }
}

void ASTStreamSettings::forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f)
{
    if (time_attribute && time_attribute->watermark_expression)
        f(nullptr, &time_attribute->watermark_expression);
}

void ASTStreamSettings::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "StreamSettings");

    if (!subscribe_for_updates)
        w.writeInt("subscribe_for_updates", 0);

    if (unordered)
        w.writeInt("unordered", 1);

    if (tail)
        w.writeInt("tail", 1);

    if (cursor)
        w.writeFieldValue("cursor_tree", Field(cursorTreeToMap(cursor)));

    if (time_attribute)
    {
        if (time_attribute->proctime)
        {
            w.writeInt("proctime", 1);
        }
        else
        {
            w.writeString("watermark_column", time_attribute->event_time_column);
            w.writeChild("watermark_expression", time_attribute->watermark_expression);
        }

        w.writeInt("watermark_idle_timeout_ms", static_cast<Int64>(time_attribute->idle_timeout.count()));
    }

    if (window)
    {
        w.writeUInt("window_size", window->size);
        w.writeString("window_size_kind", window->size_kind.toString());
        w.writeUInt("window_slide", window->slide);
        w.writeString("window_slide_kind", window->slide_kind.toString());
    }
}

void ASTStreamSettings::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    if (r.has("subscribe_for_updates"))
        setSubscribeForUpdates(r.getInt("subscribe_for_updates") != 0);

    if (r.has("unordered"))
        setUnordered(r.getInt("unordered") != 0);

    if (r.has("tail") && r.has("cursor_tree"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`StreamSettings` 'tail' and 'cursor_tree' cannot be set together during AST JSON deserialization");

    if (r.has("tail"))
        setTail(r.getInt("tail") != 0);

    if (r.has("cursor_tree"))
    {
        Field field = r.readField("cursor_tree");
        if (field.getType() != Field::Types::Map)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`StreamSettings` 'cursor_tree' must be a Map during AST JSON deserialization");

        const auto & map = field.safeGet<Map>();
        for (const auto & element : map)
        {
            if (element.getType() != Field::Types::Tuple)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "`StreamSettings` 'cursor_tree' element must be a tuple during AST JSON deserialization");

            const auto & tuple = element.safeGet<Tuple>();
            if (tuple.size() != 2 || tuple.at(0).getType() != Field::Types::String)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "`StreamSettings` 'cursor_tree' element must be a (String, integer) tuple during AST JSON deserialization");

            const auto & value = tuple.at(1);
            if (value.getType() != Field::Types::UInt64 && value.getType() != Field::Types::Int64)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "`StreamSettings` 'cursor_tree' element must be a (String, integer) tuple during AST JSON deserialization");

            if (value.getType() == Field::Types::UInt64 && value.safeGet<UInt64>() > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "`StreamSettings` 'cursor_tree' value is out of Int64 range during AST JSON deserialization");
            if (value.getType() == Field::Types::Int64 && value.safeGet<Int64>() < 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "`StreamSettings` 'cursor_tree' value must be non-negative during AST JSON deserialization");
        }

        setCursor(buildCursorTree(map));
    }

    if (r.has("proctime") && (r.has("watermark_column") || r.has("watermark_expression")))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`StreamSettings` 'proctime' cannot be set together with 'watermark_column' or 'watermark_expression' during AST JSON deserialization");

    if (!r.has("watermark_column") && !r.has("proctime") && (r.has("watermark_expression") || r.has("watermark_idle_timeout_ms")))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`StreamSettings` 'watermark_expression' and 'watermark_idle_timeout_ms' require 'watermark_column' or 'proctime' during AST JSON deserialization");

    if (r.has("watermark_column") || r.has("proctime"))
    {
        auto new_time_attribute = std::make_shared<TimeAttributeSettings>();

        if (r.has("proctime"))
        {
            new_time_attribute->proctime = true;
        }
        else
        {
            auto column = r.getString("watermark_column");
            if (column.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "`StreamSettings` 'watermark_column' must be a non-empty string during AST JSON deserialization");

            auto expression = r.readChild("watermark_expression");
            if (!expression)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "`StreamSettings` 'watermark_expression' must be present when 'watermark_column' is set during AST JSON deserialization");

            new_time_attribute->event_time_column = std::move(column);
            new_time_attribute->watermark_expression = std::move(expression);
        }

        auto idle_timeout_ms = r.getInt("watermark_idle_timeout_ms");
        if (idle_timeout_ms < 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`StreamSettings` 'watermark_idle_timeout_ms' must be non-negative during AST JSON deserialization");

        new_time_attribute->idle_timeout = std::chrono::milliseconds(idle_timeout_ms);
        setTimeAttribute(std::move(new_time_attribute));
    }

    if (!r.has("window_size") && (r.has("window_size_kind") || r.has("window_slide") || r.has("window_slide_kind")))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`StreamSettings` 'window_size_kind', 'window_slide' and 'window_slide_kind' require 'window_size' during AST JSON deserialization");

    if (r.has("window_size"))
    {
        auto size = r.getUInt("window_size");

        auto size_kind = magic_enum::enum_cast<IntervalKind::Kind>(r.getString("window_size_kind"));
        if (!size_kind)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`StreamSettings` 'window_size_kind' must be an interval kind when 'window_size' is set during AST JSON deserialization");

        if (!r.has("window_slide"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`StreamSettings` 'window_slide' must be present when 'window_size' is set during AST JSON deserialization");

        auto slide = r.getUInt("window_slide");

        auto slide_kind = magic_enum::enum_cast<IntervalKind::Kind>(r.getString("window_slide_kind"));
        if (!slide_kind)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "`StreamSettings` 'window_slide_kind' must be an interval kind when 'window_size' is set during AST JSON deserialization");

        auto new_window = std::make_shared<WindowSettings>();
        new_window->size = size;
        new_window->size_kind = *size_kind;
        new_window->slide = slide;
        new_window->slide_kind = *slide_kind;
        setWindow(std::move(new_window));
    }
}

}
