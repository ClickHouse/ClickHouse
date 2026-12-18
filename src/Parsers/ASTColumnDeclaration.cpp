#include <Parsers/ASTColumnDeclaration.h>
#include <Common/SipHash.h>
#include <Common/quoteString.h>
#include <Parsers/ASTCollation.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTWithAlias.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

const char * toString(ColumnDefaultSpecifier kind)
{
    switch (kind)
    {
        case ColumnDefaultSpecifier::Empty: return "";
        case ColumnDefaultSpecifier::Default: return "DEFAULT";
        case ColumnDefaultSpecifier::Materialized: return "MATERIALIZED";
        case ColumnDefaultSpecifier::Alias: return "ALIAS";
        case ColumnDefaultSpecifier::Ephemeral: return "EPHEMERAL";
        case ColumnDefaultSpecifier::AutoIncrement: return "AUTO_INCREMENT";
    }
}

ColumnDefaultSpecifier columnDefaultSpecifierFromString(std::string_view str)
{
    if (str.empty()) return ColumnDefaultSpecifier::Empty;
    if (str == "DEFAULT") return ColumnDefaultSpecifier::Default;
    if (str == "MATERIALIZED") return ColumnDefaultSpecifier::Materialized;
    if (str == "ALIAS") return ColumnDefaultSpecifier::Alias;
    if (str == "EPHEMERAL") return ColumnDefaultSpecifier::Ephemeral;
    if (str == "AUTO_INCREMENT") return ColumnDefaultSpecifier::AutoIncrement;
    if (!str.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown column default specifier: '{}'", str);
    return ColumnDefaultSpecifier::Empty;
}

ColumnDefaultSpecifier toColumnDefaultSpecifier(ColumnDefaultKind kind)
{
    switch (kind)
    {
        case ColumnDefaultKind::Default: return ColumnDefaultSpecifier::Default;
        case ColumnDefaultKind::Materialized: return ColumnDefaultSpecifier::Materialized;
        case ColumnDefaultKind::Alias: return ColumnDefaultSpecifier::Alias;
        case ColumnDefaultKind::Ephemeral: return ColumnDefaultSpecifier::Ephemeral;
    }
}

ColumnDefaultKind toColumnDefaultKind(ColumnDefaultSpecifier specifier)
{
    switch (specifier)
    {
        case ColumnDefaultSpecifier::Empty:
        case ColumnDefaultSpecifier::Default:
        case ColumnDefaultSpecifier::AutoIncrement:
            return ColumnDefaultKind::Default;
        case ColumnDefaultSpecifier::Materialized: return ColumnDefaultKind::Materialized;
        case ColumnDefaultSpecifier::Alias: return ColumnDefaultKind::Alias;
        case ColumnDefaultSpecifier::Ephemeral: return ColumnDefaultKind::Ephemeral;
    }
}

void ASTColumnDeclaration::resetChild(IndexSlot slot)
{
    UInt8 idx = getIndex(slot);
    if (idx == kNotSet)
        return;
    children.erase(children.begin() + idx);
    setIndex(slot, kNotSet);
    /// After erasing at position `idx`, all greater indices must be decremented.
    for (IndexSlot other_slot : magic_enum::enum_values<IndexSlot>())
    {
        UInt8 other_idx = getIndex(other_slot);
        if (other_idx != kNotSet && other_idx > idx)
            setIndex(other_slot, other_idx - 1);
    }
}

namespace
{
/// The `COLUMN_UUID` literal of a column declaration, if any. The UUID is a distinct `Field` type that no
/// other child of a column declaration can produce, so the child does not need an index slot. A UUID literal
/// can still appear as the value of a typed slot (e.g. `DEFAULT` in `clickhouse_json`), so only a child that
/// is not referenced by any slot can be the `COLUMN_UUID` clause.
std::optional<size_t> findUUIDLiteralIndex(const ASTs & children, UInt32 packed_indices)
{
    auto is_slot_child = [&](size_t index)
    {
        for (unsigned shift = 0; shift < 32; shift += 4)
        {
            const UInt8 slot_index = (packed_indices >> shift) & 0xF;
            if (slot_index != 0xF && slot_index == index)
                return true;
        }
        return false;
    };

    for (size_t i = 0; i < children.size(); ++i)
    {
        if (is_slot_child(i))
            continue;
        if (const auto * literal = children[i]->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::UUID)
            return i;
    }
    return std::nullopt;
}
}

UUID ASTColumnDeclaration::getUUID() const
{
    if (auto index = findUUIDLiteralIndex(children, packed_indices))
        return children[*index]->as<ASTLiteral &>().value.safeGet<UUID>();
    return UUIDHelpers::Nil;
}

bool ASTColumnDeclaration::hasUUID() const
{
    return findUUIDLiteralIndex(children, packed_indices).has_value();
}

void ASTColumnDeclaration::setUUID(UUID uuid)
{
    if (uuid == UUIDHelpers::Nil)
    {
        resetUUID();
        return;
    }

    setUUIDClause(uuid);
}

void ASTColumnDeclaration::setUUIDClause(UUID uuid)
{
    if (auto index = findUUIDLiteralIndex(children, packed_indices))
    {
        children[*index]->as<ASTLiteral &>().value = Field(uuid);
        return;
    }

    /// Appended last, which is also where `formatImpl` prints it, so equivalent ASTs have the same child
    /// order and therefore the same tree hash.
    children.push_back(make_intrusive<ASTLiteral>(Field(uuid)));
}

void ASTColumnDeclaration::resetUUID()
{
    const auto index = findUUIDLiteralIndex(children, packed_indices);
    if (!index)
        return;

    children.erase(children.begin() + static_cast<ptrdiff_t>(*index));
    /// Erasing a child shifts the indices of all slots after it.
    for (IndexSlot slot : magic_enum::enum_values<IndexSlot>())
    {
        UInt8 slot_index = getIndex(slot);
        if (slot_index != kNotSet && slot_index > *index)
            setIndex(slot, slot_index - 1);
    }
}

ASTPtr ASTColumnDeclaration::clone() const
{
    const auto res = make_intrusive<ASTColumnDeclaration>(*this);
    res->children.clear();
    res->packed_indices = kAllNotSet;

    if (auto node = getType())
        res->setType(node->clone());
    if (auto node = getDefaultExpression())
        res->setDefaultExpression(node->clone());
    if (auto node = getComment())
        res->setComment(node->clone());
    if (auto node = getCodec())
        res->setCodec(node->clone());
    /// `ParserColumnDeclaration` inserts `settings` right after `codec`, before `statistics_desc`,
    /// `ttl` and `collation`; reproduce that order so the copy has the same shape - and the same
    /// tree hash - as the original.
    if (auto node = getSettings())
        res->setSettings(node->clone());
    if (auto node = getStatisticsDesc())
        res->setStatisticsDesc(node->clone());
    if (auto node = getTTL())
        res->setTTL(node->clone());
    if (auto node = getCollation())
        res->setCollation(node->clone());
    if (hasUUID())
        res->setUUIDClause(getUUID());

    return res;
}

void ASTColumnDeclaration::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    /// `name` is part of `getID`, which the default implementation hashes. The rest of the
    /// non-child members carry meaning and must be hashed here: `x UInt8 DEFAULT 1` and
    /// `x UInt8 MATERIALIZED 1` differ only in `default_specifier`.
    /// The expected size is for 64-bit targets; the layout differs on 32-bit ones (the wasm parser build).
    static_assert(sizeof(void *) != 8 || sizeof(*this) == 64, "If members were added to ASTColumnDeclaration, hash them here unless they are purely cosmetic.");
    hash_state.update(default_specifier);
    hash_state.update(null_modifier.has_value());
    if (null_modifier.has_value())
        hash_state.update(*null_modifier);
    hash_state.update(static_cast<UInt8>(ephemeral_default));
    hash_state.update(static_cast<UInt8>(primary_key_specifier));
    /// The role each child plays (the type, the default expression, the comment, ...) is recorded
    /// only in `packed_indices`. Without it, `x UInt8 COMMENT 'a'` and `x UInt8 TTL 'a'` would
    /// hash equally: both have the same literal as the only child besides the type.
    hash_state.update(packed_indices);
    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
}

void ASTColumnDeclaration::formatImpl(WriteBuffer & ostr, const FormatSettings & format_settings, FormatState & state, FormatStateStacked frame) const
{
    format_settings.writeIdentifier(ostr, name, /*ambiguous=*/true);

    if (auto type = getType())
    {
        ostr << ' ';
        type->format(ostr, format_settings, state, frame);
    }

    if (null_modifier)
    {
        ostr << ' '
                      << (*null_modifier ? "" : "NOT ") << "NULL" ;
    }

    if (auto default_expression = getDefaultExpression())
    {
        ostr << ' ' << toString(default_specifier);
        if (!ephemeral_default)
        {
            ostr << ' ';
            auto nested_frame = frame;
            if (auto * ast_alias = dynamic_cast<ASTWithAlias *>(default_expression.get()); ast_alias && !ast_alias->tryGetAlias().empty())
                nested_frame.need_parens = true;
            default_expression->format(ostr, format_settings, state, nested_frame);
        }
    }
    else if (default_specifier == ColumnDefaultSpecifier::AutoIncrement)
    {
        /// `AUTO_INCREMENT` is the only specifier the parser allows without an expression; it must still be
        /// printed, otherwise formatting silently drops it — and with it the rejection of the column under
        /// `compatibility_ignore_auto_increment_in_create_table = 0` when the formatted query is executed.
        ostr << ' ' << toString(default_specifier);
    }

    if (auto comment = getComment())
    {
        ostr << ' '  << "COMMENT"  << ' ';
        comment->format(ostr, format_settings, state, frame);
    }

    if (auto codec = getCodec())
    {
        ostr << ' ';
        codec->format(ostr, format_settings, state, frame);
    }

    if (auto statistics_desc = getStatisticsDesc())
    {
        ostr << ' ';
        statistics_desc->format(ostr, format_settings, state, frame);
    }

    if (auto ttl = getTTL())
    {
        ostr << ' '  << "TTL"  << ' ';
        auto nested_frame = frame;
        if (auto * ast_alias = dynamic_cast<ASTWithAlias *>(ttl.get()); ast_alias && !ast_alias->tryGetAlias().empty())
            nested_frame.need_parens = true;
        ttl->format(ostr, format_settings, state, nested_frame);
    }

    /// The specifier survives only where the parser does not normalize it away (`ALTER TABLE ...
    /// ADD/MODIFY COLUMN`): `ParserCreateQuery` moves per-column PRIMARY KEY into the storage
    /// definition and clears it. Not printing it would silently drop it from the formatted query.
    if (primary_key_specifier)
        ostr << ' ' << "PRIMARY KEY";

    if (auto collation = getCollation())
    {
        ostr << ' '  << "COLLATE"  << ' ';
        collation->format(ostr, format_settings, state, frame);
    }

    if (auto settings = getSettings())
    {
        ostr << ' '  << "SETTINGS"  << ' ' << '(';
        settings->format(ostr, format_settings, state, frame);
        ostr << ')';
    }

    if (hasUUID())
    {
        ostr << ' '  << "COLUMN_UUID"  << ' ' << quoteString(toString(getUUID()));
    }
}

void ASTColumnDeclaration::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "ColumnDeclaration");
    w.writeString("name", name);

    if (default_specifier != ColumnDefaultSpecifier::Empty)
        w.writeString("default_specifier", std::string_view(toString(default_specifier)));

    if (null_modifier.has_value())
        w.writeBool("null_modifier", *null_modifier);

    w.writeBool("ephemeral_default", ephemeral_default);
    w.writeBool("primary_key_specifier", primary_key_specifier);

    if (hasUUID())
        w.writeString("uuid", toString(getUUID()));

    w.writeChild("data_type", getType());
    w.writeChild("default_expression", getDefaultExpression());
    w.writeChild("comment", getComment());
    w.writeChild("codec", getCodec());
    w.writeChild("statistics_desc", getStatisticsDesc());
    w.writeChild("ttl", getTTL());
    w.writeChild("collation", getCollation());
    w.writeChild("settings", getSettings());
}

void ASTColumnDeclaration::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    name = r.getString("name");

    String spec = r.getString("default_specifier");
    default_specifier = columnDefaultSpecifierFromString(spec);

    if (r.has("null_modifier"))
        null_modifier = r.getBool("null_modifier");

    ephemeral_default = r.getBool("ephemeral_default");
    primary_key_specifier = r.getBool("primary_key_specifier");

    /// `ParserColumnDeclaration` produces this slot only through `ParserDataType`, whose top-level node
    /// is always a data type (`ASTDataType`/`ASTEnumDataType`/`ASTTupleDataType`), and downstream code
    /// (`InterpreterCreateQuery::getColumnType`, `AlterCommand::parse`) hands it to `DataTypeFactory`.
    /// Reject any other subtree so malformed `clickhouse_json` fails here with `BAD_ARGUMENTS` instead of
    /// formatting parser-impossible DDL or failing later inside the factory.
    ASTPtr data_type = r.readChild("data_type");
    if (data_type && !dynamic_cast<const ASTDataType *>(data_type.get()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`ColumnDeclaration` 'data_type' must be a data type during AST JSON deserialization");
    setType(std::move(data_type));

    ASTPtr default_expression = r.readChild("default_expression");

    /// Validate the (default_specifier, default_expression) pair so that it mirrors what the parser and `formatImpl` allow.
    /// `formatImpl` emits the default clause only when a `default_expression` is present, prefixing it with the specifier keyword.
    /// Therefore a `default_expression` without a specifier would be formatted with no keyword (e.g. `DEFAULT`/`MATERIALIZED`/`ALIAS`),
    /// and a specifier without an expression would be silently dropped.
    /// The only specifier the parser allows without an expression is `AUTO_INCREMENT`; for `EPHEMERAL` the parser always synthesizes
    /// an expression (and sets `ephemeral_default`), so it requires an expression here as well.
    if (default_expression && default_specifier == ColumnDefaultSpecifier::Empty)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "A 'default_expression' was provided without a 'default_specifier' during AST JSON deserialization");

    /// The parser never combines `AUTO_INCREMENT` with an expression (it is an alternative branch to the
    /// `DEFAULT`/`MATERIALIZED`/`ALIAS`/`EPHEMERAL` expression forms), and formatting such a pair would emit
    /// parser-impossible DDL.
    if (default_expression && default_specifier == ColumnDefaultSpecifier::AutoIncrement)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "A 'default_expression' cannot be combined with the `AUTO_INCREMENT` 'default_specifier' during AST JSON deserialization");

    if (!default_expression
        && default_specifier != ColumnDefaultSpecifier::Empty
        && default_specifier != ColumnDefaultSpecifier::AutoIncrement)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "A 'default_specifier' '{}' was provided without a 'default_expression' during AST JSON deserialization",
            toString(default_specifier));

    setDefaultExpression(std::move(default_expression));

    /// These sub-slots are parser-produced as fixed concrete types and are downcast later
    /// (`InterpreterCreateQuery` reads `comment->as<ASTLiteral &>()` and `settings->as<ASTSetQuery &>()`;
    /// the compression/statistics factories take the parser-shaped `CODEC`/`STATISTICS` `ASTFunction`s,
    /// which `readSpecialFunctionChild` validates down to their argument list). Validate them
    /// so malformed `clickhouse_json` fails with `BAD_ARGUMENTS` instead of a later internal cast.
    /// `ttl`/`default_expression` are arbitrary expressions and stay untyped.
    setComment(r.readStringLiteralChild("comment"));
    setCodec(r.readSpecialFunctionChild("codec", "CODEC"));
    /// `ParserColumnDeclaration` inserts `settings` right after `codec`; reproduce that order so
    /// the restored AST has the same shape - and the same tree hash - as a parsed one.
    setSettings(r.readChildOfType<ASTSetQuery>("settings"));
    setStatisticsDesc(r.readSpecialFunctionChild("statistics_desc", "STATISTICS"));
    setTTL(r.readExpressionChild("ttl"));
    setCollation(r.readChildOfType<ASTCollation>("collation"));

    if (r.has("uuid"))
        setUUIDClause(parseFromString<UUID>(r.getString("uuid")));
}

void ASTColumnDeclaration::forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f)
{
    auto callIfSet = [&](IndexSlot slot)
    {
        UInt8 idx = getIndex(slot);
        if (idx != kNotSet)
            f(nullptr, &children[idx]);
    };
    callIfSet(TYPE);
    callIfSet(DEFAULT_EXPR);
    callIfSet(COMMENT);
    callIfSet(CODEC);
    callIfSet(STATS);
    callIfSet(TTL);
    callIfSet(COLLATION);
    callIfSet(SETTINGS);
    if (auto index = findUUIDLiteralIndex(children, packed_indices))
        f(nullptr, &children[*index]);
}
}
