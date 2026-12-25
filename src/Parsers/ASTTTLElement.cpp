#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>
#include <Parsers/ASTTTLElement.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTFormatting.h>
#include <Parsers/ASTWithAlias.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/Lexer.h>
#include <IO/Operators.h>
#include <Parsers/ASTJSONHelpers.h>
#include <Parsers/ASTJSONReadHelpers.h>

#include <Poco/JSON/Array.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{

bool startsWithKeywordRejectedAfterModifyTTL(std::string_view text)
{
    size_t word_size = 0;
    while (word_size < text.size() && (isWordCharASCII(text[word_size]) || text[word_size] == '$'))
        ++word_size;

    const std::string_view word = text.substr(0, word_size);
    for (Keyword keyword : {Keyword::MATERIALIZE, Keyword::REMOVE, Keyword::MODIFY})
        if (equalsCaseInsensitive(word, toStringView(keyword)))
            return true;
    return false;
}

/// `ParserTTLElement` reads a TTL expression starting with `<identifier> =` after a `GROUP BY ... SET` element
/// as one more assignment of that element.
bool startsWithAssignment(std::string_view text)
{
    Lexer lexer(text.data(), text.data() + text.size());
    auto next_significant_token = [&]
    {
        Token token = lexer.nextToken();
        while (!token.isSignificant())
            token = lexer.nextToken();
        return token;
    };
    const Token first = next_significant_token();
    if (first.type != TokenType::BareWord && first.type != TokenType::QuotedIdentifier)
        return false;
    return next_significant_token().type == TokenType::Equals;
}

}

ASTPtr ASTTTLElement::clone() const
{
    auto clone = make_intrusive<ASTTTLElement>(*this);
    clone->children.clear();
    clone->ttl_expr_pos = -1;
    clone->where_expr_pos = -1;
    clone->group_by_key.clear();
    clone->group_by_assignments.clear();
    clone->recompression_codec.reset();

    /// In the order of `ParserTTLElement`, so that the clone has the same tree hash.
    clone->setExpression(clone->ttl_expr_pos, getExpression(ttl_expr_pos, true));
    clone->setExpression(clone->where_expr_pos, getExpression(where_expr_pos, true));

    ASTs keys;
    keys.reserve(group_by_key.size());
    for (const auto & expr : group_by_key)
        keys.push_back(expr->clone());
    ASTs assignments;
    assignments.reserve(group_by_assignments.size());
    for (const auto & expr : group_by_assignments)
        assignments.push_back(expr->clone());
    clone->setGroupBy(std::move(keys), std::move(assignments));

    if (recompression_codec)
        clone->setRecompressionCodec(recompression_codec->clone());

    return clone;
}

void ASTTTLElement::removeChild(const ASTPtr & child)
{
    const auto it = std::find(children.begin(), children.end(), child);
    if (it == children.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "AST subtree not found in children");

    const auto index = static_cast<int>(it - children.begin());
    children.erase(it);
    if (ttl_expr_pos > index)
        --ttl_expr_pos;
    if (where_expr_pos > index)
        --where_expr_pos;
}

void ASTTTLElement::setGroupBy(ASTs keys, ASTs assignments)
{
    for (const auto & expr : group_by_key)
        removeChild(expr);
    for (const auto & expr : group_by_assignments)
        removeChild(expr);

    group_by_key = std::move(keys);
    group_by_assignments = std::move(assignments);

    children.insert(children.end(), group_by_key.begin(), group_by_key.end());
    children.insert(children.end(), group_by_assignments.begin(), group_by_assignments.end());
}

void ASTTTLElement::setRecompressionCodec(ASTPtr codec)
{
    if (recompression_codec)
        removeChild(recompression_codec);

    recompression_codec = std::move(codec);

    if (recompression_codec)
        children.push_back(recompression_codec);
}

void ASTTTLElement::forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f)
{
    for (auto & expr : group_by_key)
        f(nullptr, &expr);
    for (auto & expr : group_by_assignments)
        f(nullptr, &expr);
    f(nullptr, &recompression_codec);
}

void ASTTTLElement::updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const
{
    static_assert(sizeof(void *) != 8 || sizeof(*this) == 144, "If members were added to ASTTTLElement, hash them here unless they are purely cosmetic.");
    hash_state.update(mode);
    hash_state.update(destination_type);
    hash_state.update(destination_name.size());
    hash_state.update(destination_name);
    hash_state.update(destination_database.size());
    hash_state.update(destination_database);
    hash_state.update(if_exists);

    /// The keys and the assignments of `GROUP BY` and the codec of `RECOMPRESS` are children and
    /// are hashed as such; their numbers tell which child is which.
    hash_state.update(group_by_key.size());
    hash_state.update(group_by_assignments.size());
    hash_state.update(recompression_codec != nullptr);

    IAST::updateTreeHashImpl(hash_state, ignore_aliases);
}

void ASTTTLElement::writeJSON(WriteBuffer & out) const
{
    JSONObjectWriter w(out, "TTLElement");
    w.writeString("mode", magic_enum::enum_name(mode));
    w.writeString("destination_type", magic_enum::enum_name(destination_type));

    if (!destination_name.empty())
        w.writeString("destination_name", destination_name);

    if (!destination_database.empty())
        w.writeString("destination_database", destination_database);

    w.writeBool("if_exists", if_exists);
    w.writeChild("ttl_expr", ttl());
    w.writeChild("where_expr", where());

    if (!group_by_key.empty())
    {
        w.writeKey("group_by_key");
        w.writeArray(group_by_key);
    }

    if (!group_by_assignments.empty())
    {
        w.writeKey("group_by_assignments");
        w.writeArray(group_by_assignments);
    }

    w.writeChild("recompression_codec", recompression_codec);
}

void ASTTTLElement::readJSON(const Poco::JSON::Object & json)
{
    JSONObjectReader r(json);

    String mode_str = r.getString("mode");
    if (auto mode_opt = magic_enum::enum_cast<TTLMode>(mode_str))
        mode = *mode_opt;
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown 'mode' value in JSON AST for TTLElement: '{}'", mode_str);

    String dest_type_str = r.getString("destination_type");
    if (auto dest_opt = magic_enum::enum_cast<DataDestinationType>(dest_type_str))
        destination_type = *dest_opt;
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown 'destination_type' value in JSON AST for TTLElement: '{}'", dest_type_str);

    destination_name = r.getString("destination_name");
    destination_database = r.getString("destination_database");
    if_exists = r.getBool("if_exists");

    auto ttl_child = r.readExpressionChild("ttl_expr");
    if (!ttl_child)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Required field 'ttl_expr' is missing in JSON AST for TTLElement");
    setTTL(std::move(ttl_child));

    auto where_child = r.readExpressionChild("where_expr");
    if (where_child)
    {
        /// `ParserTTLElement` accepts `WHERE` only after `DELETE`, the only mode that applies it.
        if (mode != TTLMode::DELETE)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'where_expr' is only valid for TTL DELETE during AST JSON deserialization");
        setWhere(std::move(where_child));
    }

    ASTs keys;
    auto arr = r.getArray("group_by_key");
    if (arr)
    {
        for (unsigned int i = 0; i < arr->size(); ++i)
        {
            auto child_obj = arr->getObject(i);
            if (!child_obj)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Null element at index {} in 'group_by_key' array during AST JSON deserialization", i);
            keys.push_back(IAST::createFromJSON(*child_obj));
        }
    }

    ASTs assignments;
    arr = r.getArray("group_by_assignments");
    if (arr)
    {
        for (unsigned int i = 0; i < arr->size(); ++i)
        {
            auto child_obj = arr->getObject(i);
            if (!child_obj)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Null element at index {} in 'group_by_assignments' array during AST JSON deserialization", i);
            auto assignment = IAST::createFromJSON(*child_obj);
            /// `TTLDescription::getTTLFromAST` does `ast->as<const ASTAssignment &>()` for each element.
            if (!assignment || !assignment->as<ASTAssignment>())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Element at index {} in 'group_by_assignments' must be an assignment during AST JSON deserialization", i);
            assignments.push_back(std::move(assignment));
        }
    }

    /// As `ParserTTLElement` does, they are added to `children` after the `TTL` and `WHERE` expressions.
    setGroupBy(std::move(keys), std::move(assignments));

    /// `RECOMPRESS` is not a free-form expression slot: `ParserTTLElement` always fills it through
    /// `ParserCodec`, so it is a `CODEC(...)` function with a non-empty argument list, and
    /// `TTLDescription::getTTLFromAST` hands the node to `CompressionCodecFactory::validateCodecAndGetPreprocessedAST`,
    /// which assumes that shape. Only `RECOMPRESS` carries a codec; `formatImpl` drops it for every other
    /// mode, so a codec on a non-`RECOMPRESS` element would be silently lost.
    setRecompressionCodec(r.readSpecialFunctionChild("recompression_codec", "CODEC"));
    if (mode == TTLMode::RECOMPRESS && !recompression_codec)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Required field 'recompression_codec' is missing for RECOMPRESS mode during AST JSON deserialization");
    if (mode != TTLMode::RECOMPRESS && recompression_codec)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'recompression_codec' is only valid for TTL RECOMPRESS during AST JSON deserialization");

    /// Only `TTL ... TO DISK/VOLUME '<name>'` and `TTL ... TO TABLE [db.]table` (mode `MOVE`) carry a
    /// destination. `ParserTTLElement` produces exactly `DISK`, `VOLUME` or `TABLE` with a non-empty name
    /// there, a database only for `TABLE` and `IF EXISTS` never for it; every other mode leaves the
    /// destination at its default (`DELETE`, no name). Reject the parser-impossible shapes a malformed
    /// `clickhouse_json` could carry: another destination for `MOVE` (which would reach the
    /// `LOGICAL_ERROR` branch in `formatImpl`), an empty `MOVE` destination name (mirrors the sibling
    /// `MOVE_PARTITION` check in `ASTAlterCommand`), or any destination state on a non-`MOVE` mode.
    if (mode == TTLMode::MOVE)
    {
        if (destination_type != DataDestinationType::DISK && destination_type != DataDestinationType::VOLUME
            && destination_type != DataDestinationType::TABLE)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "TTL MOVE requires a DISK, VOLUME or TABLE 'destination_type' during AST JSON deserialization");
        if (destination_name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "TTL MOVE requires a non-empty 'destination_name' during AST JSON deserialization");
        if (destination_type == DataDestinationType::TABLE && if_exists)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'if_exists' is not valid for TTL MOVE TO TABLE during AST JSON deserialization");
        if (destination_type != DataDestinationType::TABLE && !destination_database.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'destination_database' is only valid for TTL MOVE TO TABLE during AST JSON deserialization");
    }
    else if (destination_type != DataDestinationType::DELETE || !destination_name.empty() || !destination_database.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'destination_type'/'destination_name' are only valid for TTL MOVE during AST JSON deserialization");

    /// `GROUP BY` is the only mode that carries `group_by_key`/`group_by_assignments`, and
    /// `ParserTTLElement` sets it only after parsing at least one grouping key. Reject the
    /// parser-impossible shapes: a `GROUP_BY` without keys (`formatImpl` would emit `GROUP BY ` with no
    /// expressions) or these fields on `DELETE`/`MOVE`/`RECOMPRESS` (where `formatImpl` drops them).
    if (mode == TTLMode::GROUP_BY)
    {
        if (group_by_key.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "TTL GROUP BY requires a non-empty 'group_by_key' during AST JSON deserialization");
    }
    else if (!group_by_key.empty() || !group_by_assignments.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "'group_by_key'/'group_by_assignments' are only valid for TTL GROUP BY during AST JSON deserialization");
}

void ASTTTLElement::formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const
{
    const bool first_in_modify_ttl = frame.modify_ttl_list && frame.list_element_index == 0;
    frame.modify_ttl_list = false;

    auto ttl_expr = ttl();
    auto nested_frame = frame;
    if (auto * ast_alias = dynamic_cast<ASTWithAlias *>(ttl_expr.get()); ast_alias && !ast_alias->tryGetAlias().empty())
        nested_frame.need_parens = true;

    bool parenthesize = false;
    if (first_in_modify_ttl || frame.list_element_index > 0)
    {
        const String formatted = formatASTWithoutWrapping(
            [&](WriteBuffer & out, FormatState & flat_state) { ttl_expr->format(out, settings, flat_state, nested_frame); });
        parenthesize = (first_in_modify_ttl && startsWithKeywordRejectedAfterModifyTTL(formatted))
            || (frame.list_element_index > 0 && startsWithAssignment(formatted));
    }
    if (parenthesize)
        ostr << '(';
    ttl_expr->format(ostr, settings, state, nested_frame);
    if (parenthesize)
        ostr << ')';

    if (mode == TTLMode::MOVE && destination_type == DataDestinationType::TABLE)
    {
        ostr << " TO TABLE ";
        if (!destination_database.empty())
            ostr << backQuoteIfNeed(destination_database) << ".";
        ostr << backQuoteIfNeed(destination_name);
    }
    else if (mode == TTLMode::MOVE)
    {
        if (destination_type == DataDestinationType::DISK)
            ostr << " TO DISK ";
        else if (destination_type == DataDestinationType::VOLUME)
            ostr << " TO VOLUME ";
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Unsupported destination type {} for TTL MOVE",
                    magic_enum::enum_name(destination_type));

        if (if_exists)
            ostr << "IF EXISTS ";

        ostr << quoteString(destination_name);
    }
    else if (mode == TTLMode::GROUP_BY)
    {
        ostr << " GROUP BY ";
        for (auto it = group_by_key.begin(); it != group_by_key.end(); ++it)
        {
            if (it != group_by_key.begin())
                ostr << ", ";
            (*it)->format(ostr, settings, state, frame);
        }

        if (!group_by_assignments.empty())
        {
            ostr << " SET ";
            for (auto it = group_by_assignments.begin(); it != group_by_assignments.end(); ++it)
            {
                if (it != group_by_assignments.begin())
                    ostr << ", ";
                (*it)->format(ostr, settings, state, frame);
            }
        }
    }
    else if (mode == TTLMode::RECOMPRESS)
    {
        ostr << " RECOMPRESS ";
        recompression_codec->format(ostr, settings, state, frame);
    }
    else if (mode == TTLMode::DELETE)
    {
        /// It would be better to output "DELETE" here but that will break compatibility with earlier versions.
    }

    if (auto where_expr = where())
    {
        ostr << " WHERE ";
        auto where_frame = frame;
        if (auto * ast_alias = dynamic_cast<ASTWithAlias *>(where_expr.get()); ast_alias && !ast_alias->tryGetAlias().empty())
            where_frame.need_parens = true;
        where_expr->format(ostr, settings, state, where_frame);
    }
}

void ASTTTLElement::setExpression(int & pos, ASTPtr && ast)
{
    if (ast)
    {
        if (pos == -1)
        {
            pos = static_cast<int>(children.size());
            children.emplace_back(ast);
        }
        else
            children[pos] = ast;
    }
    else if (pos != -1)
    {
        children[pos] = ASTPtr{};
        pos = -1;
    }
}

ASTPtr ASTTTLElement::getExpression(int  pos, bool clone) const
{
    return pos != -1 ? (clone ? children[pos]->clone() : children[pos]) : ASTPtr{};
}

}
