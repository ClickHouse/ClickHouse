#pragma once

#include <base/defines.h>
#include <Parsers/IAST.h>
#include <Parsers/ASTQueryWithOutput.h>
#include <Core/UUID.h>


namespace DB
{


/** Query specifying table name and, possibly, the database and the FORMAT section.
  */
class ASTQueryWithTableAndOutput : public ASTQueryWithOutput
{
    struct ASTQueryWithTableAndOutputFlags
    {
        using ParentFlags = ASTQueryWithOutput::ASTQueryWithOutputFlags;
        static constexpr UInt32 RESERVED_BITS = ParentFlags::RESERVED_BITS + 1;

        UInt32 _parent_reserved : ParentFlags::RESERVED_BITS;
        UInt32 is_temporary : 1;
    };
public:
    ASTPtr database;
    ASTPtr table;
    UUID uuid = UUIDHelpers::Nil;

    /// Note that flags are initialized to zero (false) by default
    ASTQueryWithTableAndOutput() = default;

    bool isTemporary() const { return flags<ASTQueryWithTableAndOutputFlags>().is_temporary; }
    void setIsTemporary(bool value) { flags<ASTQueryWithTableAndOutputFlags>().is_temporary = value; }

    String getDatabase() const;
    String getTable() const;

    // Once database or table are set they cannot be assigned with empty value
    void setDatabase(const String & name);
    void setTable(const String & name);

    void cloneTableOptions(ASTQueryWithTableAndOutput & cloned) const;

    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

protected:
    /// The classes that override it have to call this one as well.
    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(nullptr, &database);
        f(nullptr, &table);
        ASTQueryWithOutput::forEachPointerToChild(f);
    }
};


template <typename AstIDAndQueryNames>
class ASTQueryWithTableAndOutputImpl : public ASTQueryWithTableAndOutput
{
public:
    String getID(char delim) const override { return AstIDAndQueryNames::ID + (delim + getDatabase()) + delim + getTable(); }

    MutableASTPtr clone() const override
    {
        auto res = make_intrusive<ASTQueryWithTableAndOutputImpl<AstIDAndQueryNames>>(*this);
        res->children.clear();
        /// The parser adds the database/table children first and `ParserQueryWithOutput` appends
        /// the output options last; reproduce that order so the clone has the same tree hash.
        cloneTableOptions(*res);
        cloneOutputOptions(*res);
        return res;
    }

    QueryKind getQueryKind() const override { return QueryKind::Show; }

protected:
    void formatQueryImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override
    {
        ostr
            << (isTemporary() ? AstIDAndQueryNames::QueryTemporary : AstIDAndQueryNames::Query)
            << " ";

        if (database)
        {
            database->format(ostr, settings, state, frame);
            ostr << '.';
        }

        chassert(table != nullptr, "Table is empty for the ASTQueryWithTableAndOutputImpl.");
        table->format(ostr, settings, state, frame);
    }
};

}
