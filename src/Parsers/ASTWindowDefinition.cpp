#include <Parsers/ASTWindowDefinition.h>
#include <Parsers/ASTFormatting.h>

#include <Common/SipHash.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>
#include <Parsers/CommonParsers.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>

#include <algorithm>
#include <array>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

ASTPtr ASTWindowDefinition::clone() const
{
    auto result = make_intrusive<ASTWindowDefinition>();

    result->parent_window_name = parent_window_name;
    result->parent_window_name_quote = parent_window_name_quote;

    if (partition_by)
    {
        result->partition_by = partition_by->clone();
        result->children.push_back(result->partition_by);
    }

    if (order_by)
    {
        result->order_by = order_by->clone();
        result->children.push_back(result->order_by);
    }

    result->frame_is_default = frame_is_default;
    result->frame_type = frame_type;
    result->frame_begin_type = frame_begin_type;
    result->frame_begin_preceding = frame_begin_preceding;
    result->frame_end_type = frame_end_type;
    result->frame_end_preceding = frame_end_preceding;

    if (frame_begin_offset)
    {
        result->frame_begin_offset = frame_begin_offset->clone();
        result->children.push_back(result->frame_begin_offset);
    }

    if (frame_end_offset)
    {
        result->frame_end_offset = frame_end_offset->clone();
        result->children.push_back(result->frame_end_offset);
    }

    return result;
}

String ASTWindowDefinition::getID(char) const
{
    return "WindowDefinition";
}

void ASTWindowDefinition::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    /// The frame and the parent window name are not children, so the default implementation does
    /// not see them. The offsets are children and are covered by the generic walk.
    /// The expected size is for 64-bit targets; the layout differs on 32-bit ones (the wasm parser build).
    static_assert(sizeof(void *) != 8 || sizeof(*this) == 112, "If members were added to ASTWindowDefinition, hash them here unless they are purely cosmetic.");
    hash_state.update(parent_window_name.size());
    hash_state.update(parent_window_name);
    /// `parent_window_name_quote` is not hashed: formatting does not preserve quote styles, and the
    /// hash must survive a format/reparse round trip. The query result cache key mixes it in instead.
    hash_state.update(frame_is_default);
    hash_state.update(frame_type);
    hash_state.update(frame_begin_type);
    hash_state.update(frame_begin_preceding);
    hash_state.update(frame_end_type);
    hash_state.update(frame_end_preceding);
    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
}

/// The parser reads a leading bare word `UNBOUNDED` of a frame boundary as the keyword,
/// so an offset that starts with this name keeps it quoted.
static void formatFrameOffset(const IAST & offset, WriteBuffer & ostr, const IAST::FormatSettings & settings,
                              IAST::FormatState & state, const IAST::FormatStateStacked & frame)
{
    WriteBufferFromOwnString buf;
    offset.format(buf, settings, state, frame);
    std::string_view text = buf.stringView();

    std::string_view first_word(text.begin(), std::find_if_not(text.begin(), text.end(), isWordCharASCII));
    if (equalsCaseInsensitive(first_word, toStringView(Keyword::UNBOUNDED)))
    {
        settings.writeIdentifier(ostr, String(first_word), /*ambiguous=*/true);
        text.remove_prefix(first_word.size());
    }
    ostr << text;
}

void ASTWindowDefinition::formatImpl(WriteBuffer & ostr, const FormatSettings & settings,
                                     FormatState & state, FormatStateStacked format_frame) const
{
    format_frame.expression_list_prepend_whitespace = false;
    bool need_space = false;

    /// If the definition does not fit on the current line, every clause starts on a new line
    /// and the closing bracket is on its own line, as for function arguments (see ASTFormatting.h).
    const bool wrap = shouldWrapAST(ostr, state, format_frame, [&]
    {
        return formatASTWithoutWrapping([&](WriteBuffer & out, FormatState & flat_state)
        {
            formatImpl(out, settings, flat_state, format_frame);
        });
    });
    if (wrap)
        ++format_frame.indent;
    const auto write_space = [&]
    {
        if (wrap)
            writeASTNewLine(ostr, format_frame.indent);
        else
            ostr << " ";
    };

    if (wrap)
        writeASTNewLine(ostr, format_frame.indent);

    if (!parent_window_name.empty())
    {
        ostr << backQuoteIfNeed(parent_window_name);

        need_space = true;
    }

    if (partition_by)
    {
        if (need_space)
            write_space();

        ostr << "PARTITION BY ";
        partition_by->format(ostr, settings, state, format_frame);

        need_space = true;
    }

    if (order_by)
    {
        if (need_space)
            write_space();

        ostr << "ORDER BY ";
        order_by->format(ostr, settings, state, format_frame);

        need_space = true;
    }

    if (!frame_is_default)
    {
        if (need_space)
            write_space();

        /// The frame offset grammar requires the offset to be wrapped in parentheses
        /// when it is an aliased expression (e.g. `((1 + 1) AS x) PRECEDING`),
        /// because `AS` would otherwise terminate the expression parser. Pass
        /// `need_parens = true` so an aliased offset formats as `(expr AS alias)`
        /// rather than `(expr) AS alias`, which the parser cannot accept here.
        FormatStateStacked offset_frame = format_frame;
        offset_frame.need_parens = true;

        ostr << frame_type << " BETWEEN ";
        if (frame_begin_type == WindowFrameBoundaryType::Current)
        {
            ostr << "CURRENT ROW";
        }
        else if (frame_begin_type == WindowFrameBoundaryType::Unbounded)
        {
            ostr << "UNBOUNDED PRECEDING";
        }
        else
        {
            formatFrameOffset(*frame_begin_offset, ostr, settings, state, offset_frame);
            ostr << " "
                << (!frame_begin_preceding ? "FOLLOWING" : "PRECEDING");
        }
        ostr << " AND ";
        if (frame_end_type == WindowFrameBoundaryType::Current)
        {
            ostr << "CURRENT ROW";
        }
        else if (frame_end_type == WindowFrameBoundaryType::Unbounded)
        {
            ostr << "UNBOUNDED FOLLOWING";
        }
        else
        {
            formatFrameOffset(*frame_end_offset, ostr, settings, state, offset_frame);
            ostr << " "
                << (!frame_end_preceding ? "FOLLOWING" : "PRECEDING");
        }
    }

    if (wrap)
        writeASTNewLine(ostr, format_frame.indent - 1);
}

ASTPtr ASTWindowListElement::clone() const
{
    auto result = make_intrusive<ASTWindowListElement>();

    result->name = name;
    result->name_quote = name_quote;
    result->definition = definition->clone();
    result->children.push_back(result->definition);

    return result;
}

String ASTWindowListElement::getID(char) const
{
    return "WindowListElement";
}

void ASTWindowListElement::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    /// The name is what an `OVER w` reference resolves against, and it is not a child, so without
    /// this two differently named windows hash equally. Length-prefixed, otherwise the name runs
    /// into whatever `getID` writes next.
    static_assert(
        sizeof(void *) != 8 || sizeof(*this) == 72,
        "If members were added to ASTWindowListElement, hash them here unless they are purely cosmetic.");
    hash_state.update(name.size());
    hash_state.update(name);
    /// `name_quote` is not hashed, see `ASTWindowDefinition::updateTreeHashImpl`.
    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
}

void ASTWindowListElement::formatImpl(WriteBuffer & ostr, const FormatSettings & settings,
                                      FormatState & state, FormatStateStacked frame) const
{
    ostr << backQuoteIfNeed(name);
    ostr << " AS (";
    definition->format(ostr, settings, state, frame);
    ostr << ")";
}

void ASTWindowDefinition::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "WindowDefinition");
    if (!parent_window_name.empty())
    {
        w.writeString("parent_window_name", parent_window_name);
        w.writeQuote("parent_window_name_quote", parent_window_name_quote);
    }
    w.writeChild("partition_by", partition_by);
    w.writeChild("order_by", order_by);
    if (!frame_is_default)
    {
        w.writeBool("frame_is_default", false);
        switch (frame_type)
        {
            case WindowFrameType::ROWS:
                w.writeString("frame_type", "ROWS");
                break;
            case WindowFrameType::GROUPS:
                w.writeString("frame_type", "GROUPS");
                break;
            case WindowFrameType::RANGE:
                w.writeString("frame_type", "RANGE");
                break;
        }
        switch (frame_begin_type)
        {
            case WindowFrameBoundaryType::Unbounded:
                w.writeString("frame_begin_type", "Unbounded");
                break;
            case WindowFrameBoundaryType::Current:
                w.writeString("frame_begin_type", "Current");
                break;
            case WindowFrameBoundaryType::Offset:
                w.writeString("frame_begin_type", "Offset");
                break;
        }
        w.writeChild("frame_begin_offset", frame_begin_offset);
        w.writeBool("frame_begin_preceding", frame_begin_preceding);
        switch (frame_end_type)
        {
            case WindowFrameBoundaryType::Unbounded:
                w.writeString("frame_end_type", "Unbounded");
                break;
            case WindowFrameBoundaryType::Current:
                w.writeString("frame_end_type", "Current");
                break;
            case WindowFrameBoundaryType::Offset:
                w.writeString("frame_end_type", "Offset");
                break;
        }
        w.writeChild("frame_end_offset", frame_end_offset);
        w.writeBool("frame_end_preceding", frame_end_preceding);
    }
}

void ASTWindowListElement::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "WindowListElement");
    w.writeString("name", name);
    w.writeQuote("name_quote", name_quote);
    w.writeChild("definition", definition);
}

static WindowFrameType parseFrameType(const String & s)
{
    if (s == "ROWS") return WindowFrameType::ROWS;
    if (s == "GROUPS") return WindowFrameType::GROUPS;
    if (s == "RANGE") return WindowFrameType::RANGE;
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown WindowFrame FrameType: '{}'", s);
}

static WindowFrameBoundaryType parseBoundaryType(const String & s)
{
    if (s == "Unbounded") return WindowFrameBoundaryType::Unbounded;
    if (s == "Current") return WindowFrameBoundaryType::Current;
    if (s == "Offset") return WindowFrameBoundaryType::Offset;
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown WindowFrame BoundaryType: '{}'", s);
}

void ASTWindowDefinition::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    parent_window_name = r.getString("parent_window_name");
    parent_window_name_quote = r.readQuote("parent_window_name_quote");

    /// `partition_by` and `order_by` are parser-owned `ASTExpressionList`s; the analyzer builds an
    /// expression list from `partition_by` and a sort list from `order_by` (whose children must be
    /// `ASTOrderByElement`). Reject other node types from malformed `clickhouse_json` here.
    auto child = r.readChildOfType<ASTExpressionList>("partition_by");
    if (child)
    {
        partition_by = child;
        children.push_back(partition_by);
    }

    child = r.readChildOfType<ASTExpressionList>("order_by");
    if (child)
    {
        for (const auto & order_by_element : child->children)
            if (!order_by_element || !order_by_element->as<ASTOrderByElement>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Window 'order_by' elements must be order-by elements during AST JSON deserialization");
        order_by = child;
        children.push_back(order_by);
    }

    /// `frame_is_default` gates whether `formatImpl` emits the frame clause at all, so
    /// the presence of frame fields must agree with it. `writeJSON` emits `frame_is_default`
    /// (always `false`) together with the full set of frame fields only for a non-default
    /// frame, and emits none of them for a default frame. Reject any inconsistent input so
    /// frame semantics cannot be silently dropped on the next format.
    const bool has_frame_is_default = r.has("frame_is_default");
    /// `frame_is_default` defaults to `true` (see the header), so an absent key is a default frame.
    frame_is_default = has_frame_is_default ? r.getBool("frame_is_default") : true;

    static constexpr std::array frame_field_keys = {
        "frame_type",
        "frame_begin_type",
        "frame_begin_offset",
        "frame_begin_preceding",
        "frame_end_type",
        "frame_end_offset",
        "frame_end_preceding",
    };

    if (frame_is_default)
    {
        /// `writeJSON` does not emit `frame_is_default` for a default frame, but accept an
        /// explicit `frame_is_default: true` as well; in either case no frame field may be present.
        for (const char * key : frame_field_keys)
            if (r.has(key))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Field '{}' is present for a default-frame window during AST JSON deserialization", key);
    }
    else
    {
        if (!r.has("frame_type"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'frame_type' for a non-default-frame window during AST JSON deserialization");
        if (!r.has("frame_begin_type"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'frame_begin_type' for a non-default-frame window during AST JSON deserialization");
        if (!r.has("frame_end_type"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'frame_end_type' for a non-default-frame window during AST JSON deserialization");

        frame_type = parseFrameType(r.getString("frame_type"));
        frame_begin_type = parseBoundaryType(r.getString("frame_begin_type"));

        child = r.readChild("frame_begin_offset");
        if (child)
        {
            frame_begin_offset = child;
            children.push_back(frame_begin_offset);
        }
        if (frame_begin_type == WindowFrameBoundaryType::Offset && !frame_begin_offset)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'frame_begin_offset' for Offset frame boundary during AST JSON deserialization");
        /// The parser attaches an offset expression only for an `Offset` boundary, and `formatImpl` hides
        /// it for `CURRENT ROW`/`UNBOUNDED`; but `QueryTreeBuilder::buildWindow` resolves the child whenever
        /// the pointer exists, so a hidden offset on a non-`Offset` boundary is parser-impossible. Reject it.
        if (frame_begin_type != WindowFrameBoundaryType::Offset && frame_begin_offset)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'frame_begin_offset' is only valid for an Offset frame boundary during AST JSON deserialization");

        if (!r.has("frame_begin_preceding"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'frame_begin_preceding' for a non-default-frame window during AST JSON deserialization");
        frame_begin_preceding = r.getBool("frame_begin_preceding");
        if (frame_begin_type != WindowFrameBoundaryType::Offset && !frame_begin_preceding)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'frame_begin_preceding' must be true for a non-Offset frame boundary during AST JSON deserialization");

        frame_end_type = parseBoundaryType(r.getString("frame_end_type"));

        child = r.readChild("frame_end_offset");
        if (child)
        {
            frame_end_offset = child;
            children.push_back(frame_end_offset);
        }
        if (frame_end_type == WindowFrameBoundaryType::Offset && !frame_end_offset)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'frame_end_offset' for Offset frame boundary during AST JSON deserialization");
        if (frame_end_type != WindowFrameBoundaryType::Offset && frame_end_offset)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'frame_end_offset' is only valid for an Offset frame boundary during AST JSON deserialization");

        if (!r.has("frame_end_preceding"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'frame_end_preceding' for a non-default-frame window during AST JSON deserialization");
        frame_end_preceding = r.getBool("frame_end_preceding");
        if (frame_end_type != WindowFrameBoundaryType::Offset && frame_end_preceding)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'frame_end_preceding' must be false for a non-Offset frame boundary during AST JSON deserialization");
    }
}

void ASTWindowListElement::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);
    name = r.getString("name");
    name_quote = r.readQuote("name_quote");
    if (name.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'name' for WindowListElement during AST JSON deserialization");

    auto child = r.readChild("definition");
    if (!child)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'definition' for WindowListElement during AST JSON deserialization");
    if (!child->as<ASTWindowDefinition>())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected ASTWindowDefinition for 'definition' of WindowListElement during AST JSON deserialization");
    definition = child;
    children.push_back(definition);
}

}
