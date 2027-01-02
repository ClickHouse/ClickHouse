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
    const ASTSetQuery * settings = nullptr;
    const ASTExpressionList * dependencies = nullptr;
    const ASTTimeInterval * period = nullptr;
    const ASTTimeInterval * offset = nullptr;
    const ASTTimeInterval * spread = nullptr;
    RefreshScheduleKind schedule_kind{RefreshScheduleKind::UNKNOWN};
    RefreshMode mode = RefreshMode::Replace;

    bool isAppend() const { return mode != RefreshMode::Replace; }
    bool isIncremental() const { return mode == RefreshMode::AppendIncremental; }

    String getID(char) const override { return "Refresh strategy definition"; }

    MutableASTPtr clone() const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & s, FormatState & state, FormatStateStacked frame) const override;

    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(reinterpret_cast<const IAST **>(&settings), nullptr);
        f(reinterpret_cast<const IAST **>(&dependencies), nullptr);
        f(reinterpret_cast<const IAST **>(&period), nullptr);
        f(reinterpret_cast<const IAST **>(&offset), nullptr);
        f(reinterpret_cast<const IAST **>(&spread), nullptr);
    }
};

}
