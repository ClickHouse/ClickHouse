#pragma once

#include <Parsers/IAST.h>

#include <Core/Streaming/Settings.h>

namespace DB
{

/// Streaming query settings attached to a table expression:
///   FROM t STREAM [BOUNDED]
///                 [UNORDERED]
///                 [CURSOR '{...}' | TAIL]
///                 [(WATERMARK FOR <col> AS <expr> | PROCTIME) [IDLE TIMEOUT <interval>]]
///                 [TUMBLE <interval> | HOP <interval> EVERY <interval>]
///
struct ASTStreamSettings : public IAST
{
    bool subscribe_for_updates = true;
    bool unordered = false;
    bool tail = false;
    CursorTreeNodePtr cursor;
    TimeAttributeSettingsPtr time_attribute;
    WindowSettingsPtr window;

public:
    String getID(char) const override { return "ASTStreamSettings"; }
    ASTPtr clone() const override;
    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;
    bool hasTweaks() const;

    void setSubscribeForUpdates(bool subscribe_for_updates_);
    void setUnordered(bool unordered_);
    void setTail(bool tail_);
    void setCursor(CursorTreeNodePtr cursor_);
    void setTimeAttribute(TimeAttributeSettingsPtr time_attribute_);
    void setWindow(WindowSettingsPtr window_);

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;
    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;
};

}
