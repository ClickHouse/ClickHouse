#pragma once

#include <Parsers/IAST.h>
#include <Storages/ColumnDefault.h>

namespace Poco::JSON { class Object; }

namespace DB
{

/// Default specifier for column declarations - compatible with ColumnDefaultKind plus Empty and AutoIncrement
enum class ColumnDefaultSpecifier : UInt8
{
    Empty = 0,
    Default,
    Materialized,
    Alias,
    Ephemeral,
    AutoIncrement
};

const char * toString(ColumnDefaultSpecifier kind);
ColumnDefaultSpecifier columnDefaultSpecifierFromString(std::string_view str);
ColumnDefaultSpecifier toColumnDefaultSpecifier(ColumnDefaultKind kind);
ColumnDefaultKind toColumnDefaultKind(ColumnDefaultSpecifier specifier);

/** Name, type, default-specifier, default-expression, comment-expression.
 *  The type is optional if default-expression is specified.
 */
class ASTColumnDeclaration : public IAST
{
public:
    ColumnDefaultSpecifier default_specifier = ColumnDefaultSpecifier::Empty;

    std::optional<bool> null_modifier;
    bool ephemeral_default : 1 = false;
    bool primary_key_specifier : 1 = false;

private:
    /// Source of truth for a plain (non-parameterized) column name. For a parameterized name
    /// (`{name:Identifier}`) the name is stored as the NAME child instead and this is left empty.
    String name;

    /// Pack 9 indices (4 bits each) into a single UInt64. 0xF means "not set".
    static constexpr UInt8 kNotSet = 0xF;
    static constexpr UInt64 kAllNotSet = 0xFFFFFFFFFFFFFFFFULL;

    /// Bit positions for each index (4 bits each)
    enum IndexSlot : UInt8
    {
        TYPE = 0,
        DEFAULT_EXPR = 4,
        COMMENT = 8,
        CODEC = 12,
        STATS = 16,
        TTL = 20,
        COLLATION = 24,
        SETTINGS = 28,
        NAME = 32
    };

    UInt64 packed_indices = kAllNotSet;

    UInt8 getIndex(IndexSlot slot) const { return (packed_indices >> slot) & 0xF; }
    void setIndex(IndexSlot slot, UInt8 val) { packed_indices = (packed_indices & ~(0xFULL << slot)) | (static_cast<UInt64>(val) << slot); }

    ASTPtr getChildOrNull(IndexSlot slot) const
    {
        UInt8 idx = getIndex(slot);
        return idx == kNotSet ? nullptr : children[idx];
    }

    void setChild(IndexSlot slot, ASTPtr && node)
    {
        if (!node)
            return;

        UInt8 idx = getIndex(slot);
        if (idx != kNotSet)
            children[idx] = std::move(node);
        else
        {
            setIndex(slot, static_cast<UInt8>(children.size()));
            children.push_back(std::move(node));
        }
    }

    void resetChild(IndexSlot slot);

public:
    bool hasChildren() const { return !children.empty(); }
    ASTPtr getType() const { return getChildOrNull(TYPE); }
    ASTPtr getDefaultExpression() const { return getChildOrNull(DEFAULT_EXPR); }
    ASTPtr getComment() const { return getChildOrNull(COMMENT); }
    ASTPtr getCodec() const { return getChildOrNull(CODEC); }
    ASTPtr getStatisticsDesc() const { return getChildOrNull(STATS); }
    ASTPtr getTTL() const { return getChildOrNull(TTL); }
    ASTPtr getCollation() const { return getChildOrNull(COLLATION); }
    ASTPtr getSettings() const { return getChildOrNull(SETTINGS); }

    /// Name of the column: the `name` member for a plain name, or the NAME identifier child's
    /// resolved name for a parameterized name (`{name:Identifier}`), which is empty before substitution.
    String getName() const;

    /// The NAME identifier child: null for a plain name (stored in the `name` member), non-null only
    /// for a parameterized name.
    ASTPtr getNameIdentifier() const { return getChildOrNull(NAME); }

    void setName(ASTPtr && node);
    void setName(const String & name);

    void setType(ASTPtr && node) { setChild(TYPE, std::move(node)); }
    void resetType() { resetChild(TYPE); }
    void setDefaultExpression(ASTPtr && node) { setChild(DEFAULT_EXPR, std::move(node)); }
    void resetDefaultExpression() { resetChild(DEFAULT_EXPR); }
    void setComment(ASTPtr && node) { setChild(COMMENT, std::move(node)); }
    void setCodec(ASTPtr && node) { setChild(CODEC, std::move(node)); }
    void setStatisticsDesc(ASTPtr && node) { setChild(STATS, std::move(node)); }
    void setTTL(ASTPtr && node) { setChild(TTL, std::move(node)); }
    void setCollation(ASTPtr && node) { setChild(COLLATION, std::move(node)); }
    void setSettings(ASTPtr && node) { setChild(SETTINGS, std::move(node)); }

    String getID(char delim) const override { return "ColumnDeclaration" + (delim + getName()); }

    ASTPtr clone() const override;
    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;


protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & format_settings, FormatState & state, FormatStateStacked frame) const override;
    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override;

private:
    using IAST::children; /// Don't let other manipulate children directly
};

}
