#pragma once

#include <Parsers/IAST.h>

#include <Core/Streaming/Settings.h>

namespace DB
{

/// Streaming query settings attached to a table expression:
///   FROM t STREAM [BOUNDED]
///                 [UNORDERED]
///                 [CURSOR '{...}' | TAIL]
///                 [WATERMARK FOR <col> AS <expr> [IDLE TIMEOUT INTERVAL N SECOND]]
///                 [TUMBLE INTERVAL N SECOND | HOP INTERVAL N SECOND EVERY INTERVAL M SECOND]
///
struct ASTStreamSettings : public IAST
{
    bool subscribe_for_updates = true;
    bool unordered = false;
    bool tail = false;
    CursorTreeNodePtr cursor;
    WatermarkSettingsPtr watermark;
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
    void setWatermark(WatermarkSettingsPtr watermark_);
    void setWindow(WindowSettingsPtr window_);

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;
    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;
};

}
