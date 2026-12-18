#pragma once

#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTTimeInterval.h>

namespace Poco::JSON { class Object; }

namespace DB
{

enum class RefreshScheduleKind : UInt8
{
    UNKNOWN = 0,
    AFTER,
    EVERY
};

enum class RefreshMode : UInt8
{
    Replace,            /// no APPEND — recompute the whole query and replace the target.
    AppendFull,         /// APPEND — append the full query result each refresh.
    AppendIncremental,  /// APPEND INCREMENTAL — append only rows committed to the source since the last refresh.
};

/// Strategy for MATERIALIZED VIEW ... REFRESH ..
class ASTRefreshStrategy : public IAST
{
public:
    ASTSetQuery * settings = nullptr;
    ASTExpressionList * dependencies = nullptr;
    ASTTimeInterval * period = nullptr;
    ASTTimeInterval * offset = nullptr;
    ASTTimeInterval * spread = nullptr;
    RefreshScheduleKind schedule_kind{RefreshScheduleKind::UNKNOWN};
    RefreshMode mode = RefreshMode::Replace;

    bool isAppend() const { return mode != RefreshMode::Replace; }
    bool isIncremental() const { return mode == RefreshMode::AppendIncremental; }
    /// `REFRESH ... IF CHANGED`: skip a scheduled refresh if none of the tables the view reads from
    /// changed since the last refresh.
    bool if_changed = false;

    String getID(char) const override { return "Refresh strategy definition"; }

    ASTPtr clone() const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    /// Includes the scalar fields and which of the intervals are present, so that two strategies
    /// differing only in the schedule kind, the mode, `IF CHANGED` or the intervals hash differently.
    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

    /// Hashes only the part of the strategy that decides what a refresh reads and produces: the mode
    /// and `IF CHANGED`. The schedule, the randomization, the dependencies and the refresh settings
    /// (retries, backoff, coordination) only decide when and how a refresh runs, so a change of them
    /// must not invalidate the `REFRESH ... IF CHANGED` watermark. Neither is the spelling: e.g.
    /// `REFRESH DEPENDS ON src` and `REFRESH AFTER 0 SECOND DEPENDS ON src` are the same schedule.
    void updateHashOfRowAffectingPart(SipHash & hash_state) const;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & s, FormatState & state, FormatStateStacked frame) const override;
};

}
