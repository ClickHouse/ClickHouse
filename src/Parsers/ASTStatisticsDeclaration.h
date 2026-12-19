#pragma once

#include <Core/Types_fwd.h>
#include <Parsers/IAST.h>
#include <Common/VectorWithMemoryTracking.h>

namespace Poco::JSON { class Object; }

namespace DB
{

class ASTFunction;

/** name BY columns TYPE typename(args) in create query
  */
class ASTStatisticsDeclaration : public IAST
{
public:
    const IAST * columns{};
    const IAST * types{};

    /** Get the text that identifies this element. */
    String getID(char) const override { return "Stat"; }

    Strings getColumnNames() const;
    Strings getTypeNames() const;

    MutableASTPtr clone() const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & s, FormatState & state, FormatStateStacked frame) const override;

    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(&columns, nullptr);
        f(&types, nullptr);
    }
};

}
