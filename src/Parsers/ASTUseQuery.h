#pragma once

#include <Parsers/IAST.h>
#include <Parsers/ASTIdentifier_fwd.h>
#include <Common/quoteString.h>
#include <IO/Operators.h>

namespace Poco::JSON { class Object; }

namespace DB
{


/** USE query
  */
class ASTUseQuery : public IAST
{
public:
    const IAST * database{};

    String getDatabase() const
    {
        String name;
        tryGetIdentifierNameInto(database, name);
        return name;
    }

    /** Get the text that identifies this element. */
    String getID(char delim) const override { return "UseQuery" + (delim + getDatabase()); }

    MutableASTPtr clone() const override
    {
        auto res = make_intrusive<ASTUseQuery>(*this);
        res->children.clear();
        if (database)
            res->set(res->database, database->clone());
        return res;
    }

    QueryKind getQueryKind() const override { return QueryKind::Use; }
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

protected:
    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(&database, nullptr);
    }

    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override
    {
        ostr << "USE ";
        database->format(ostr, settings, state, frame);
    }
};

}
