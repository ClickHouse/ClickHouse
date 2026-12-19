#pragma once

#include <Interpreters/WindowDescription.h>

#include <Parsers/IAST.h>

namespace Poco::JSON { class Object; }

namespace DB
{

struct ASTWindowDefinition : public IAST
{
    std::string parent_window_name;

    ASTPtr partition_by;

    ASTPtr order_by;

    bool frame_is_default = true;
    WindowFrame::FrameType frame_type = WindowFrame::FrameType::RANGE;
    WindowFrame::BoundaryType frame_begin_type = WindowFrame::BoundaryType::Unbounded;
    ASTPtr frame_begin_offset;
    bool frame_begin_preceding = true;
    WindowFrame::BoundaryType frame_end_type = WindowFrame::BoundaryType::Current;
    ASTPtr frame_end_offset;
    bool frame_end_preceding = false;

    MutableASTPtr clone() const override;

    String getID(char delimiter) const override;

    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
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

    // ASTWindowDefinition
    ASTPtr definition;

    MutableASTPtr clone() const override;

    String getID(char delimiter) const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;

    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(nullptr, &definition);
    }
};

}
