#pragma once

#include <Core/IdentifierName.h>
#include <Parsers/IAST.h>
#include <Parsers/WindowFrameType.h>

namespace Poco::JSON { class Object; }

namespace DB
{

struct ASTWindowDefinition : public IAST
{
    std::string parent_window_name;

    ASTPtr partition_by;

    ASTPtr order_by;

    bool frame_is_default = true;
    WindowFrameType frame_type = WindowFrameType::RANGE;
    WindowFrameBoundaryType frame_begin_type = WindowFrameBoundaryType::Unbounded;
    ASTPtr frame_begin_offset;
    bool frame_begin_preceding = true;
    WindowFrameBoundaryType frame_end_type = WindowFrameBoundaryType::Current;
    ASTPtr frame_end_offset;
    bool frame_end_preceding = false;
    /// Quoting of the parent window name as written in the query. Last, so it fits in the tail padding.
    IdentifierPartQuote parent_window_name_quote = IdentifierPartQuote::Unquoted;

    ASTPtr clone() const override;

    String getID(char delimiter) const override;

    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override
    {
        f(nullptr, &partition_by);
        f(nullptr, &order_by);
        f(nullptr, &frame_begin_offset);
        f(nullptr, &frame_end_offset);
    }


protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;
};

struct ASTWindowListElement : public IAST
{
    String name;
    /// Quoting of the window name as written in the query.
    IdentifierPartQuote name_quote = IdentifierPartQuote::Unquoted;

    // ASTWindowDefinition
    ASTPtr definition;

    ASTPtr clone() const override;

    String getID(char delimiter) const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;
};

}
