#include <Parsers/Mongo/ParserMongoAggregateQuery.h>

#include <cmath>
#include <functional>
#include <limits>
#include <string_view>

#include <Core/Field.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/Mongo/MongoConstants.h>
#include <Parsers/Mongo/ParserMongoAggregateExpression.h>
#include <Parsers/Mongo/ParserMongoFilter.h>
#include <Parsers/Mongo/Utils.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int NOT_IMPLEMENTED;
}

namespace Mongo
{

namespace
{

std::string_view stringView(const rapidjson::Value & value)
{
    return {value.GetString(), value.GetStringLength()};
}

ASTPtr makeLiteral(Field value)
{
    return make_intrusive<ASTLiteral>(std::move(value));
}

/// Aliases the expression to the name of the field it produces, unless it already is exactly that
/// column - `SELECT UserID AS UserID` only adds noise to the generated query.
ASTPtr withAlias(ASTPtr expression, const std::string & name)
{
    const auto * identifier = expression->as<ASTIdentifier>();
    if (identifier && identifier->name() == name)
        return expression;
    expression->setAlias(name);
    return expression;
}

ASTPtr makeCollectionSource(const std::string & database, const std::string & collection)
{
    if (database.empty())
        return make_intrusive<ASTTableIdentifier>(collection);
    return make_intrusive<ASTTableIdentifier>(database, collection);
}

/// `*`, or `* EXCEPT (a, b)` when some of the columns of the source are replaced or removed.
ASTPtr makeAsterisk(const VectorWithMemoryTracking<std::string> & excluded)
{
    auto asterisk = make_intrusive<ASTAsterisk>();
    if (excluded.empty())
        return asterisk;

    /// The transformer is not strict on purpose: a `$set` that introduces a new field must not
    /// fail because the source has no column of that name yet. It matches by pattern, so that a
    /// field takes the fields below it with it: the nested document of a table is a set of columns
    /// whose names are the dotted paths of its fields, and a stage that removes or replaces a field
    /// removes or replaces the whole subdocument it names.
    auto except_transformer = make_intrusive<ASTColumnsExceptTransformer>();
    String pattern;
    for (const auto & name : excluded)
        pattern += (pattern.empty() ? "" : "|") + fieldSubtreePattern(name);
    except_transformer->setPattern(std::move(pattern));

    auto transformers = make_intrusive<ASTColumnsTransformerList>();
    transformers->children.push_back(std::move(except_transformer));

    asterisk->transformers = transformers;
    asterisk->children.push_back(std::move(transformers));
    return asterisk;
}

/// Whether `path` is the field `subtree` or a field below it.
bool isInSubtree(const std::string & path, const std::string & subtree)
{
    return path == subtree || (path.starts_with(subtree) && path.size() > subtree.size() && path[subtree.size()] == '.');
}

/** Whether the column `name` of the rows a select reads is a column of the rows it produces, with
  * the same values: a `*` that does not exclude it, a subtree matcher that covers it, or the column
  * itself. A column replaced by a computed one of the same name, or renamed, is not carried.
  */
bool selectListCarries(const ASTPtr & select_list, const std::string & name)
{
    for (const auto & child : select_list->children)
    {
        if (const auto * asterisk = child->as<ASTAsterisk>())
        {
            if (!asterisk->transformers)
                return true;
            bool excluded = false;
            for (const auto & transformer : asterisk->transformers->children)
            {
                const auto * except = transformer->as<ASTColumnsExceptTransformer>();
                if (!except || !except->getPattern())
                    return false;
                auto fields = fieldsOfSubtreePattern(*except->getPattern());
                if (!fields)
                    return false;
                for (const auto & field : *fields)
                    excluded = excluded || isInSubtree(name, field);
            }
            if (!excluded)
                return true;
        }
        else if (auto field = fieldOfSubtreeMatcher(*child))
        {
            if (isInSubtree(name, *field))
                return true;
        }
        else if (const auto * identifier = child->as<ASTIdentifier>())
        {
            if (identifier->name() == name && identifier->getAliasOrColumnName() == name)
                return true;
        }
    }
    return false;
}

/** The `SELECT` a pipeline is being translated into, and the ones already finished below it.
  *
  * A stage either fills a clause that is still free, or wraps everything built so far into a
  * subquery and starts a new select on top of it.
  */
class SelectChain
{
public:
    explicit SelectChain(ASTPtr source_) : source(std::move(source_)) { }

    /// `nullptr` means `SELECT *`.
    ASTPtr select_list;
    ASTPtr where;
    ASTPtr group_by;
    ASTPtr having;
    ASTPtr order_by;
    ASTPtr limit;
    ASTPtr offset;
    ASTPtr array_join;

    /// The order the documents of the stream are in, which the accumulators of a `$group` that
    /// depend on it are lowered through (see `MongoGroupOrder`).
    MongoGroupOrder order;

    /// The sizes of the expressions translated for the stages of the pipeline so far, bounded together
    /// (see `MongoExpressionSizeBudget`): each stage keeps what it translates, so many stages of
    /// expressions that pass the bound one by one would otherwise make an unbounded query.
    MongoExpressionSizeBudget budget;

    /// True when `order` was established by the `ORDER BY` of this select, so that its keys name the
    /// columns this select produces rather than the ones it reads.
    bool order_of_this_select = false;

    /// True when nothing but a `WHERE` has been collected, so a stage that produces the list of
    /// columns can be folded into the select being built.
    [[nodiscard]] bool onlyFiltered() const { return !select_list && !group_by && !having && !order_by && !limit && !offset; }

    void wrap()
    {
        /** A select that builds documents of its own - a projection, a grouping - does not have to
          * carry the sort keys of the rows it reads into them, so they remain fields the next stage
          * can name only when it passes them through unchanged. Keys of the `ORDER BY` of this
          * select already name the columns it produces.
          */
        if (select_list && !order_of_this_select)
        {
            for (const auto & key : order.keys)
            {
                const auto * identifier = key.first->as<ASTIdentifier>();
                if (!identifier || !selectListCarries(select_list, identifier->name()))
                {
                    order.keys_in_scope = false;
                    break;
                }
            }
        }
        order_of_this_select = false;

        auto union_query = make_intrusive<ASTSelectWithUnionQuery>();
        auto list_of_selects = make_intrusive<ASTExpressionList>();
        list_of_selects->children.push_back(build());
        union_query->list_of_selects = list_of_selects;
        union_query->children.push_back(list_of_selects);

        source = make_intrusive<ASTSubquery>(std::move(union_query));
        select_list = nullptr;
        where = nullptr;
        group_by = nullptr;
        having = nullptr;
        order_by = nullptr;
        limit = nullptr;
        offset = nullptr;
        array_join = nullptr;
    }

    /// Appends the documents of another pipeline to the stream, for `$unionWith`.
    void unionWith(ASTPtr other_select)
    {
        wrap();
        auto & union_query = source->as<ASTSubquery &>().children[0]->as<ASTSelectWithUnionQuery &>();
        union_query.list_of_selects->children.push_back(std::move(other_select));
        /// The mode has to be spelled out for every select but the first: the interpreter reads
        /// `list_of_modes`, and only the formatter falls back to `union_mode`.
        union_query.union_mode = SelectUnionMode::UNION_ALL;
        union_query.list_of_modes.push_back(SelectUnionMode::UNION_ALL);
        union_query.set_of_modes.insert(SelectUnionMode::UNION_ALL);
    }

    /// Gives the table the select reads an alias, unless it has one already, and returns that alias.
    String aliasSource()
    {
        auto * with_alias = dynamic_cast<ASTWithAlias *>(source.get());
        chassert(with_alias);
        if (with_alias->alias.empty())
            with_alias->setAlias(String(MONGO_INPUT_TABLE_ALIAS));
        return with_alias->alias;
    }

    [[nodiscard]] ASTPtr build() const
    {
        auto select = make_intrusive<ASTSelectQuery>();

        ASTPtr projection = select_list;
        if (!projection)
        {
            projection = make_intrusive<ASTExpressionList>();
            projection->children.push_back(makeAsterisk({}));
        }
        select->setExpression(ASTSelectQuery::Expression::SELECT, std::move(projection));

        auto table_expression = make_intrusive<ASTTableExpression>();
        if (source->as<ASTTableIdentifier>())
            table_expression->database_and_table_name = source;
        else
            table_expression->subquery = source;
        table_expression->children.push_back(source);

        auto element = make_intrusive<ASTTablesInSelectQueryElement>();
        element->table_expression = table_expression;
        element->children.push_back(std::move(table_expression));

        auto tables = make_intrusive<ASTTablesInSelectQuery>();
        tables->children.push_back(std::move(element));

        if (array_join)
        {
            /// An `ARRAY JOIN` is an element of its own, following the table it applies to.
            auto array_join_element = make_intrusive<ASTTablesInSelectQueryElement>();
            array_join_element->array_join = array_join->clone();
            array_join_element->children.push_back(array_join_element->array_join);
            tables->children.push_back(std::move(array_join_element));
        }

        select->setExpression(ASTSelectQuery::Expression::TABLES, std::move(tables));

        if (where)
            select->setExpression(ASTSelectQuery::Expression::WHERE, where->clone());
        if (group_by)
            select->setExpression(ASTSelectQuery::Expression::GROUP_BY, group_by->clone());
        if (having)
            select->setExpression(ASTSelectQuery::Expression::HAVING, having->clone());
        if (order_by)
            select->setExpression(ASTSelectQuery::Expression::ORDER_BY, order_by->clone());
        if (limit)
            select->setExpression(ASTSelectQuery::Expression::LIMIT_LENGTH, limit->clone());
        if (offset)
            select->setExpression(ASTSelectQuery::Expression::LIMIT_OFFSET, offset->clone());

        return select;
    }

private:
    ASTPtr source;
};

/** Binds the references of the computed fields of a stage to the documents the stage reads.
  *
  * The fields of a stage are computed from the documents the stage reads: a field the stage adds is
  * seen only by the stages that follow. The select of a stage aliases every computed field to its
  * name, and a reference to a column the rows do not have is resolved by the analyzer to an alias -
  * `prefer_column_name_to_alias` protects only a name that is a column - so
  * `{a: {$literal: 2}, b: {$ifNull: ["$a", 99]}}` would read the sibling `a` rather than the
  * missing field of the input. A reference that another field of the stage could capture this way
  * is qualified with the alias of the table the select reads, which no alias captures: it reads
  * the column of the input, or fails when the input has none, instead of answering another field.
  */
void qualifySiblingReferences(SelectChain & chain, VectorWithMemoryTracking<MongoProjectedField> & fields)
{
    auto is_sibling = [&](const std::string & reference, size_t self)
    {
        for (size_t j = 0; j < fields.size(); ++j)
        {
            if (j == self || fieldOfSubtreeMatcher(*fields[j].expression))
                continue;
            if (isInSubtree(reference, fields[j].name) || isInSubtree(fields[j].name, reference))
                return true;
        }
        return false;
    };

    std::string input_alias;
    auto qualified = [&](const ASTIdentifier & identifier) -> ASTPtr
    {
        if (input_alias.empty())
            input_alias = chain.aliasSource();
        Strings parts{input_alias};
        parts.insert(parts.end(), identifier.name_parts.begin(), identifier.name_parts.end());
        auto result = make_intrusive<ASTIdentifier>(std::move(parts));
        result->setAlias(identifier.tryGetAlias());
        return result;
    };

    VectorWithMemoryTracking<IAST *> stack;
    for (size_t i = 0; i < fields.size(); ++i)
    {
        auto & expression = fields[i].expression;
        if (fieldOfSubtreeMatcher(*expression))
            continue;
        if (const auto * identifier = expression->as<ASTIdentifier>())
        {
            if (is_sibling(identifier->name(), i))
                expression = qualified(*identifier);
            continue;
        }
        stack.assign(1, expression.get());
        while (!stack.empty())
        {
            IAST * node = stack.back();
            stack.pop_back();
            for (auto & child : node->children)
            {
                if (const auto * identifier = child->as<ASTIdentifier>())
                {
                    if (is_sibling(identifier->name(), i))
                        child = qualified(*identifier);
                }
                else
                    stack.push_back(child.get());
            }
        }
    }
}

/** The `HAVING` of an aggregation of the whole stream - a `$count`, a `$group` by `null` - that
  * drops its one row when the stream is empty. Mongo produces no document out of no documents, while
  * an aggregation without keys produces one row over an empty input, unless the session happens to
  * set `empty_result_for_aggregation_by_empty_set`; the stage must not depend on that.
  */
ASTPtr makeNonEmptyStreamCondition()
{
    return makeASTFunction("greater", makeASTFunction("count"), makeLiteral(Field(UInt64(0))));
}

/// A required member of the document of a stage.
const rapidjson::Value & requireStageMember(const rapidjson::Value & stage, const char * name, std::string_view stage_name)
{
    if (!stage.IsObject())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '{}' must be a document", stage_name);
    auto it = stage.FindMember(name);
    if (it == stage.MemberEnd())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'{}' must have a '{}' field", stage_name, name);
    return it->value;
}

/// A count of documents: `$limit`, `$skip` and the size of `$sample`. A driver may send a whole
/// number as a double, and Extended JSON in its relaxed form does so as well.
UInt64 parseCount(const rapidjson::Value & value, std::string_view stage, bool positive)
{
    if (!value.IsNumber() || value.GetDouble() != std::floor(value.GetDouble()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '{}' must be a whole number", stage);

    const double count = value.GetDouble();
    if (count < (positive ? 1 : 0))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "The argument of '{}' must be a {} number", stage, positive ? "positive" : "non negative");
    if (count > double(std::numeric_limits<Int64>::max()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '{}' is too large", stage);

    return static_cast<UInt64>(count);
}

ASTPtr translatePipeline(const rapidjson::Value & pipeline, ASTPtr source, const std::shared_ptr<QueryMetadata> & metadata);

void translateMatch(SelectChain & chain, const rapidjson::Value & stage, const std::shared_ptr<QueryMetadata> & metadata)
{
    if (!stage.IsObject())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$match' must be a document");

    /// A `$match` that follows a stage which builds new documents filters those documents, so it
    /// has to run on top of them rather than on the collection.
    if (!chain.onlyFiltered())
        chain.wrap();

    ASTPtr condition;
    ParserMongoFilter filter(copyValue(stage, metadata->getAllocator()), metadata, "");
    if (!filter.parseImpl(condition))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot translate the filter of '$match'");

    /// An empty `$match` matches everything.
    if (!condition)
        return;

    chain.budget.charge(condition);
    chain.where = chain.where ? makeASTFunction("and", chain.where, condition) : condition;
}

void translateGroup(SelectChain & chain, const rapidjson::Value & stage)
{
    if (!stage.IsObject())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$group' must be a document");
    auto id_it = stage.FindMember("_id");
    if (id_it == stage.MemberEnd())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The '$group' stage must have an '_id'");

    if (!chain.onlyFiltered())
        chain.wrap();

    /// The order of the documents a `$group` produces is undefined in Mongo, so the stream has no
    /// order after it; the one it consumed is what its accumulators are lowered through.
    const MongoGroupOrder order = std::move(chain.order);
    chain.order = {};

    auto select_list = make_intrusive<ASTExpressionList>();
    auto group_by = make_intrusive<ASTExpressionList>();

    if (id_it->value.IsNull())
    {
        /// `{"_id": null}` aggregates the whole stream into one document.
        select_list->children.push_back(withAlias(makeLiteral(Field()), "_id"));
    }
    else
    {
        VectorWithMemoryTracking<MongoProjectedField> key_fields;
        expandMongoProjectedField("_id", id_it->value, key_fields, chain.budget);
        for (auto & field : key_fields)
        {
            /// The key is both grouped by and selected, so it is charged a second time for its copy.
            chain.budget.charge(field.expression);
            group_by->children.push_back(field.expression->clone());
            select_list->children.push_back(withAlias(field.expression, field.name));
        }
    }

    for (auto it = stage.MemberBegin(); it != stage.MemberEnd(); ++it)
    {
        std::string name(stringView(it->name));
        if (name == "_id")
            continue;
        auto accumulator = parseMongoAccumulator(it->value, order);
        chain.budget.charge(accumulator);
        select_list->children.push_back(withAlias(std::move(accumulator), name));
    }

    chain.select_list = std::move(select_list);
    if (!group_by->children.empty())
        chain.group_by = std::move(group_by);
    else
        chain.having = makeNonEmptyStreamCondition();
}

void translateProject(SelectChain & chain, const rapidjson::Value & stage)
{
    if (!stage.IsObject() || stage.MemberCount() == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$project' must be a non empty document");

    VectorWithMemoryTracking<MongoProjectedField> fields;
    VectorWithMemoryTracking<std::string> excluded;

    /** Translates the projection of one field. A nested document of a projection projects the fields
      * below it the way their dotted paths would: `{"profile": {"name": 1}}` keeps `profile.name` as
      * `{"profile.name": 1}` does, rather than computing a document whose `name` is the number one.
      * Only in a projection is a number a flag; in the document of a `$set` it is data.
      */
    std::function<void(std::string, const rapidjson::Value &)> project_field = [&](std::string name, const rapidjson::Value & value)
    {
        if (name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A field name of a projection must not be empty");

        /// A number or a boolean says whether to keep the field; only a document or a `$` prefixed
        /// expression computes one.
        const bool is_flag = value.IsBool() || value.IsNumber();
        if (is_flag)
        {
            const bool included = value.IsBool() ? value.GetBool() : value.GetDouble() != 0;
            /// A kept field is kept with the fields below it: the nested document of a table is a
            /// set of columns whose names are the dotted paths of its fields, so `{"profile": 1}`
            /// keeps `profile` and every `profile.<...>` there is.
            if (included)
                fields.push_back({name, makeFieldSubtreeMatcher(name)});
            else
                excluded.push_back(std::move(name));
            return;
        }

        const bool is_nested_projection = value.IsObject() && value.MemberCount() > 0
            && !stringView(value.MemberBegin()->name).starts_with("$") && !tryParseMongoConstant(value);
        if (is_nested_projection)
        {
            for (auto it = value.MemberBegin(); it != value.MemberEnd(); ++it)
            {
                std::string nested(stringView(it->name));
                if (nested.empty())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "A field name of a projection must not be empty");
                project_field(name + "." + nested, it->value);
            }
            return;
        }

        expandMongoProjectedField(name, value, fields, chain.budget);
    };

    for (auto it = stage.MemberBegin(); it != stage.MemberEnd(); ++it)
        project_field(std::string(stringView(it->name)), it->value);

    if (!fields.empty())
    {
        /// Mongo rejects an exclusion inside an inclusion projection, with one exception: the
        /// implicit `_id` may always be suppressed; any other exclusion is an error rather than
        /// being silently ignored.
        const bool excludes_object_id = std::erase(excluded, "_id") > 0;
        if (!excluded.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The argument of '$project' must not mix inclusion and exclusion of fields, except an exclusion of '_id'");

        /// An inclusion keeps `_id` unless it is excluded, in front of the fields it names: the
        /// key of a `$group` and the `_id` column of a table come through a `$project` that does
        /// not mention them. The matcher selects nothing from a rowset that has no `_id`.
        if (!excludes_object_id && !stage.HasMember("_id"))
            fields.insert(fields.begin(), {"_id", makeFieldSubtreeMatcher("_id")});
    }

    if (!chain.onlyFiltered())
        chain.wrap();
    qualifySiblingReferences(chain, fields);

    auto select_list = make_intrusive<ASTExpressionList>();

    if (fields.empty())
    {
        /// Nothing is included, so the stage only removes fields.
        select_list->children.push_back(makeAsterisk(excluded));
    }
    else
    {
        for (auto & field : fields)
        {
            /// A matcher of a subtree keeps the names of the columns it selects, and carries no
            /// alias: it stands for however many columns the subdocument holds.
            if (fieldOfSubtreeMatcher(*field.expression))
                select_list->children.push_back(field.expression);
            else
                select_list->children.push_back(withAlias(field.expression, field.name));
        }
    }

    chain.select_list = std::move(select_list);
}

void translateSet(SelectChain & chain, const rapidjson::Value & stage)
{
    if (!stage.IsObject() || stage.MemberCount() == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$set' must be a non empty document");

    VectorWithMemoryTracking<MongoProjectedField> fields;
    for (auto it = stage.MemberBegin(); it != stage.MemberEnd(); ++it)
        expandMongoProjectedField(std::string(stringView(it->name)), it->value, fields, chain.budget);

    /// `$set` keeps every field of the document and adds its own on top, so the select it produces
    /// starts from `*`; a field it replaces is dropped from that `*` first.
    if (chain.select_list || chain.group_by || chain.order_by || chain.limit || chain.offset)
        chain.wrap();

    /** The names of the stage itself are what is replaced, not the leaves they expand into: a
      * `{$set: {profile: {name: "y"}}}` replaces the whole `profile` subdocument, so the columns
      * of every field below it - `profile.age` of a row that has one - go away with it, the same
      * way `$project` and `$unset` treat the name of a field as its whole subtree. Excluding only
      * the expanded leaves would leave the old siblings of the new document in the result.
      */
    VectorWithMemoryTracking<std::string> replaced;
    replaced.reserve(stage.MemberCount());
    for (auto it = stage.MemberBegin(); it != stage.MemberEnd(); ++it)
        replaced.emplace_back(stringView(it->name));
    qualifySiblingReferences(chain, fields);

    auto select_list = make_intrusive<ASTExpressionList>();
    select_list->children.push_back(makeAsterisk(replaced));
    for (auto & field : fields)
        select_list->children.push_back(withAlias(field.expression, field.name));

    chain.select_list = std::move(select_list);
}

void translateSort(SelectChain & chain, const rapidjson::Value & stage)
{
    if (!stage.IsObject() || stage.MemberCount() == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$sort' must be a non empty document");

    /** A `$sort` orders the documents the stage before it produced. A key that the select being built
      * computes - a field replaced by a `$project` or a `$set`, the key or an accumulator of a
      * `$group` - shares its name with a column of the rows the select reads, and an `ORDER BY` in
      * the same select would be resolved to that column (`prefer_column_name_to_alias`) rather than
      * to the computed value. So the select is closed off first unless it carries every key through
      * unchanged.
      */
    bool computes_a_key = false;
    if (chain.select_list)
        for (auto it = stage.MemberBegin(); it != stage.MemberEnd(); ++it)
            computes_a_key = computes_a_key || !selectListCarries(chain.select_list, std::string(stringView(it->name)));

    if (chain.order_by || chain.limit || chain.offset || chain.group_by || chain.having || computes_a_key)
        chain.wrap();

    auto order_by = make_intrusive<ASTExpressionList>();
    MongoGroupOrder order;
    for (auto it = stage.MemberBegin(); it != stage.MemberEnd(); ++it)
    {
        if (!it->value.IsInt64() || (it->value.GetInt64() != 1 && it->value.GetInt64() != -1))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED, "The direction of '$sort' on '{}' must be 1 or -1", stringView(it->name));

        if (it->name.GetStringLength() == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The name of a '$sort' field must not be empty");

        const int direction = static_cast<int>(it->value.GetInt64());
        auto key = make_intrusive<ASTIdentifier>(String(stringView(it->name)));
        auto element = make_intrusive<ASTOrderByElement>();
        element->children.push_back(key);
        element->direction = direction;
        /// A `null` or a missing value orders before every other value in Mongo: first in an
        /// ascending sort and last in a descending one.
        element->nulls_direction = -1;
        element->nulls_direction_was_explicitly_specified = true;
        order_by->children.push_back(std::move(element));
        order.keys.emplace_back(std::move(key), direction);
    }

    for (const auto & [key, direction] : order.keys)
    {
        auto guard = makeSortKeyIsNotArrayCondition(key->as<ASTIdentifier &>().name());
        chain.where = chain.where ? makeASTFunction("and", chain.where, std::move(guard)) : std::move(guard);
    }

    chain.order_by = std::move(order_by);
    /// A `$group` that follows reads its documents in this order, which is what Mongo defines the
    /// value of `$first`, `$last`, `$push`, `$firstN` and `$lastN` by.
    chain.order = std::move(order);
    chain.order_of_this_select = true;
}

void translateCount(SelectChain & chain, const rapidjson::Value & stage)
{
    if (!stage.IsString() || stage.GetStringLength() == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$count' must be the name of the resulting field");

    if (!chain.onlyFiltered())
        chain.wrap();

    auto select_list = make_intrusive<ASTExpressionList>();
    select_list->children.push_back(withAlias(makeASTFunction("count"), std::string(stringView(stage))));
    chain.select_list = std::move(select_list);
    chain.having = makeNonEmptyStreamCondition();
}

void translateUnset(SelectChain & chain, const rapidjson::Value & stage)
{
    VectorWithMemoryTracking<std::string> removed;
    if (stage.IsString())
        removed.emplace_back(stringView(stage));
    else if (stage.IsArray())
    {
        for (const auto & name : stage.GetArray())
        {
            if (!name.IsString())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$unset' must name fields");
            removed.emplace_back(stringView(name));
        }
    }
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$unset' must be a field name or an array of them");

    if (removed.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'$unset' must name at least one field");

    for (const auto & name : removed)
        if (name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'$unset' must not name an empty field");

    if (!chain.onlyFiltered())
        chain.wrap();

    auto select_list = make_intrusive<ASTExpressionList>();
    select_list->children.push_back(makeAsterisk(removed));
    chain.select_list = std::move(select_list);
}

void translateSortByCount(SelectChain & chain, const rapidjson::Value & stage)
{
    /// `$sortByCount` is a `$group` on the expression followed by a descending `$sort` on the size
    /// of each group.
    if (!chain.onlyFiltered())
        chain.wrap();

    auto key = parseMongoAggregateExpression(stage);
    /// The key is kept twice, as the column `_id` and as the grouping key, so both copies are
    /// charged to the budget of the pipeline, the second one before it is made.
    chain.budget.charge(key);
    chain.budget.charge(key);

    auto select_list = make_intrusive<ASTExpressionList>();
    select_list->children.push_back(withAlias(key->clone(), "_id"));
    select_list->children.push_back(withAlias(makeASTFunction("count"), "count"));
    chain.select_list = std::move(select_list);

    auto group_by = make_intrusive<ASTExpressionList>();
    group_by->children.push_back(std::move(key));
    chain.group_by = std::move(group_by);

    /** The sort is on the columns the grouping produces, so the grouping is closed off first: in the
      * same select, `_id` and `count` would name the columns of the source - which a pipeline asks
      * to win over the aliases (`prefer_column_name_to_alias`) - rather than the key and the size
      * of each group.
      */
    chain.wrap();

    auto element = make_intrusive<ASTOrderByElement>();
    element->children.push_back(make_intrusive<ASTIdentifier>("count"));
    element->direction = -1;
    element->nulls_direction = -1;
    /// Mongo leaves the order of the groups with equal counts unspecified; sorting them by the
    /// key keeps the result deterministic. The group of the documents without a key comes first,
    /// as `null` does in a sort of Mongo.
    auto tiebreak = make_intrusive<ASTOrderByElement>();
    tiebreak->children.push_back(make_intrusive<ASTIdentifier>("_id"));
    tiebreak->direction = 1;
    tiebreak->nulls_direction = -1;
    tiebreak->nulls_direction_was_explicitly_specified = true;
    auto order_by = make_intrusive<ASTExpressionList>();
    order_by->children.push_back(std::move(element));
    order_by->children.push_back(std::move(tiebreak));
    chain.order_by = std::move(order_by);

    /// The documents this stage produces are ordered by the size of the group, which is the order
    /// a `$group` after it reads them in. The tiebreak on `_id` is not part of what Mongo defines,
    /// so it is left out of the order the accumulators are lowered through.
    chain.order = {};
    chain.order.keys.emplace_back(make_intrusive<ASTIdentifier>("count"), -1);
    chain.order_of_this_select = true;
}

void translateSample(SelectChain & chain, const rapidjson::Value & stage)
{
    const auto & size = requireStageMember(stage, "size", "$sample");

    if (chain.order_by || chain.limit || chain.offset)
        chain.wrap();

    /// Mongo picks the documents at random, which is a sort on a random value.
    auto element = make_intrusive<ASTOrderByElement>();
    element->children.push_back(makeASTFunction("rand"));
    element->direction = 1;
    element->nulls_direction = 1;
    auto order_by = make_intrusive<ASTExpressionList>();
    order_by->children.push_back(std::move(element));

    chain.order_by = std::move(order_by);
    chain.limit = makeLiteral(Field(parseCount(size, "$sample", /* positive = */ false)));
    /// The documents come out in a random order, which Mongo leaves unspecified as well, so the
    /// accumulators that depend on the order have none to be lowered through.
    chain.order = {};
}

void translateUnwind(SelectChain & chain, const rapidjson::Value & stage)
{
    std::string path;
    bool preserve_empty = false;
    std::string index_name;

    if (stage.IsString())
        path = stringView(stage);
    else if (stage.IsObject())
    {
        const auto & path_value = requireStageMember(stage, "path", "$unwind");
        if (!path_value.IsString())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'path' of '$unwind' must be a field path");
        path = stringView(path_value);

        if (auto it = stage.FindMember("preserveNullAndEmptyArrays"); it != stage.MemberEnd())
            preserve_empty = it->value.IsBool() && it->value.GetBool();
        if (auto it = stage.FindMember("includeArrayIndex"); it != stage.MemberEnd() && !it->value.IsNull())
        {
            if (!it->value.IsString())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'includeArrayIndex' of '$unwind' must be a field name");
            index_name = stringView(it->value);
        }
    }
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$unwind' must be a field path or a document");

    if (!path.starts_with("$") || path.size() == 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The path of '$unwind' must be a non-empty field name starting with '$'");
    path = path.substr(1);
    if (index_name == path)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED, "The 'includeArrayIndex' of '$unwind' must name a field other than the one that is unwound");

    /** An `ARRAY JOIN` applies to the rows the select reads, so everything collected so far has to
      * be below it - including a `WHERE`, which in the pipeline filters the documents before they
      * are unwound and afterwards would see the element in place of the array.
      */
    if (chain.where || !chain.onlyFiltered() || chain.array_join)
        chain.wrap();

    /** The element of a preserved row is not the element of an array: a `LEFT ARRAY JOIN` of an
      * empty array produces the default value of the element type, while Mongo keeps the document
      * with the field empty. So the element is joined under a name of its own - which keeps the
      * array itself readable next to it - and the field is answered as `NULL` for the rows the
      * array of which holds nothing, rather than as a value no document ever held.
      */
    static constexpr std::string_view unwound_element = "__mongo_unwound";
    static constexpr std::string_view unwound_index = "__mongo_unwound_index";

    auto expressions = make_intrusive<ASTExpressionList>();
    if (preserve_empty)
        expressions->children.push_back(withAlias(make_intrusive<ASTIdentifier>(path), std::string(unwound_element)));
    else
        expressions->children.push_back(make_intrusive<ASTIdentifier>(path));

    if (!index_name.empty())
    {
        /// A second array of the same length is joined element by element with the first one.
        /// `arrayEnumerate` counts from one and Mongo's index from zero.
        auto parameters = makeASTFunction("tuple", make_intrusive<ASTIdentifier>("__mongo_index"));
        auto body = makeASTFunction("minus", make_intrusive<ASTIdentifier>("__mongo_index"), makeLiteral(Field(UInt64(1))));
        auto indexes = makeASTFunction(
            "arrayMap",
            makeASTFunction("lambda", std::move(parameters), std::move(body)),
            makeASTFunction("arrayEnumerate", make_intrusive<ASTIdentifier>(path)));
        /// It is joined under a name of its own, so that a field of the document that has the name
        /// of the index can be told apart from it and replaced by it below.
        expressions->children.push_back(withAlias(std::move(indexes), std::string(unwound_index)));
    }

    auto unwind = make_intrusive<ASTArrayJoin>();
    /// Mongo drops a document whose array is empty or missing unless it is asked to keep it, which
    /// is exactly the difference between an inner and a left `ARRAY JOIN`.
    unwind->kind = preserve_empty ? ASTArrayJoin::Kind::Left : ASTArrayJoin::Kind::Inner;
    unwind->expression_list = expressions;
    unwind->children.push_back(std::move(expressions));

    chain.array_join = std::move(unwind);

    if (preserve_empty)
    {
        /** The field takes the place of the array it was unwound from, and a row that was kept
          * although its array held nothing answers with no value at all.
          */
        auto select_list = make_intrusive<ASTExpressionList>();
        VectorWithMemoryTracking<std::string> replaced = {path};
        if (!index_name.empty())
            replaced.push_back(index_name);
        select_list->children.push_back(makeAsterisk(replaced));

        auto preserved = [&](const std::string & name)
        {
            return makeASTFunction(
                "if",
                makeASTFunction("empty", make_intrusive<ASTIdentifier>(path)),
                makeLiteral(Field()),
                make_intrusive<ASTIdentifier>(name));
        };

        select_list->children.push_back(withAlias(preserved(std::string(unwound_element)), path));
        if (!index_name.empty())
            select_list->children.push_back(withAlias(preserved(std::string(unwound_index)), index_name));
        chain.select_list = std::move(select_list);
    }
    else if (!index_name.empty())
    {
        /// A `*` does not expand to the columns an `ARRAY JOIN` introduces, so the index has to be
        /// named in the list of the select that produces it. It creates the field or overwrites the
        /// one the document already has, so a field of that name is left out of the `*`.
        auto select_list = make_intrusive<ASTExpressionList>();
        select_list->children.push_back(makeAsterisk({index_name}));
        select_list->children.push_back(withAlias(make_intrusive<ASTIdentifier>(std::string(unwound_index)), index_name));
        chain.select_list = std::move(select_list);
    }

    /** A key of the order of the stream that names the unwound field - or the field of the index -
      * would name the element in place of the array the stream was sorted by, and ordering by it
      * would no longer be the order the documents come in: sorted by an array, they are unwound
      * one array after another. So the order cannot be named any more.
      */
    for (const auto & key : chain.order.keys)
    {
        const auto * identifier = key.first->as<ASTIdentifier>();
        const bool replaced = !identifier || isInSubtree(identifier->name(), path) || isInSubtree(path, identifier->name())
            || (!index_name.empty() && (isInSubtree(identifier->name(), index_name) || isInSubtree(index_name, identifier->name())));
        if (replaced)
            chain.order.keys_in_scope = false;
    }

    /** The stages that follow see documents in which the field is one element of the array, so the
      * unwinding is closed off into a subquery of its own. Referring to the field by name in the
      * same select would otherwise be ambiguous between the array and the element.
      */
    chain.wrap();
}

void translateReplaceRoot(SelectChain & chain, const rapidjson::Value & new_root, std::string_view stage_name)
{
    if (!new_root.IsObject())
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Only a document is supported as the new root of '{}', because a field path names a column rather than a subdocument",
            stage_name);
    /// A document of no fields asks for a row of no columns, which a `SELECT` cannot produce.
    if (new_root.MemberCount() == 0)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "The new root of '{}' must be a non empty document: a document of no fields is a row of no columns, which a query has no way "
            "of producing",
            stage_name);
    if (stringView(new_root.MemberBegin()->name).starts_with("$"))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only a document is supported as the new root of '{}'", stage_name);

    VectorWithMemoryTracking<MongoProjectedField> fields;
    for (auto it = new_root.MemberBegin(); it != new_root.MemberEnd(); ++it)
        expandMongoProjectedField(std::string(stringView(it->name)), it->value, fields, chain.budget);

    if (!chain.onlyFiltered())
        chain.wrap();
    qualifySiblingReferences(chain, fields);

    auto select_list = make_intrusive<ASTExpressionList>();
    for (auto & field : fields)
        select_list->children.push_back(withAlias(field.expression, field.name));
    chain.select_list = std::move(select_list);
}

void translateUnionWith(SelectChain & chain, const rapidjson::Value & stage, const std::shared_ptr<QueryMetadata> & metadata)
{
    std::string collection;
    const rapidjson::Value * sub_pipeline = nullptr;

    if (stage.IsString())
        collection = stringView(stage);
    else if (stage.IsObject())
    {
        auto collection_it = stage.FindMember("coll");
        if (collection_it == stage.MemberEnd() || !collection_it->value.IsString())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'$unionWith' must name a collection in 'coll'");
        collection = stringView(collection_it->value);
        if (auto pipeline_it = stage.FindMember("pipeline"); pipeline_it != stage.MemberEnd())
            sub_pipeline = &pipeline_it->value;
    }
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The argument of '$unionWith' must be a collection name or a document");

    auto source = makeCollectionSource(metadata->getDatabaseName(), collection);
    ASTPtr other_select;
    if (sub_pipeline)
        other_select = translatePipeline(*sub_pipeline, std::move(source), metadata);
    else
        other_select = SelectChain(std::move(source)).build();

    chain.budget.charge(other_select);
    chain.unionWith(std::move(other_select));
}

ASTPtr translatePipeline(const rapidjson::Value & pipeline, ASTPtr source, const std::shared_ptr<QueryMetadata> & metadata)
{
    if (!pipeline.IsArray())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "A pipeline must be an array of stages");

    SelectChain chain(std::move(source));

    for (const auto & stage : pipeline.GetArray())
    {
        if (!stage.IsObject() || stage.MemberCount() != 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A stage of a pipeline must be a document holding one operator");

        const auto & member = *stage.MemberBegin();
        const auto name = stringView(member.name);

        if (name == "$match")
            translateMatch(chain, member.value, metadata);
        else if (name == "$group")
            translateGroup(chain, member.value);
        else if (name == "$project")
            translateProject(chain, member.value);
        else if (name == "$set" || name == "$addFields")
            translateSet(chain, member.value);
        else if (name == "$sort")
            translateSort(chain, member.value);
        else if (name == "$count")
            translateCount(chain, member.value);
        else if (name == "$unset")
            translateUnset(chain, member.value);
        else if (name == "$sortByCount")
            translateSortByCount(chain, member.value);
        else if (name == "$sample")
            translateSample(chain, member.value);
        else if (name == "$unwind")
            translateUnwind(chain, member.value);
        else if (name == "$replaceRoot")
            translateReplaceRoot(chain, requireStageMember(member.value, "newRoot", name), name);
        else if (name == "$replaceWith")
            translateReplaceRoot(chain, member.value, name);
        else if (name == "$unionWith")
            translateUnionWith(chain, member.value, metadata);
        else if (name == "$limit")
        {
            if (chain.limit)
                chain.wrap();
            chain.limit = makeLiteral(Field(parseCount(member.value, name, /* positive = */ true)));
        }
        else if (name == "$skip")
        {
            /// `$limit` before `$skip` takes the first documents and only then drops some of them,
            /// which is not what `LIMIT ... OFFSET ...` does.
            if (chain.limit || chain.offset)
                chain.wrap();
            chain.offset = makeLiteral(Field(parseCount(member.value, name, /* positive = */ false)));
        }
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The aggregation stage '{}' is not supported", name);
    }

    return chain.build();
}

}

bool ParserMongoAggregateQuery::parseImpl(ASTPtr & node)
{
    auto select = translatePipeline(data, makeCollectionSource(metadata->getDatabaseName(), metadata->getCollectionName()), metadata);

    /** A field path inside a stage always names a field of the document the stage receives, while
      * a stage folded into the same select - a `$sort` after a `$group` - names a field of the
      * document it produces. A `$group` that carries a field through with `$first` has both under
      * the same name, as `{"_id": ..., "SearchPhrase": {"$first": "$SearchPhrase"}}` does, and
      * without this setting the alias would shadow the column the group is computed from.
      */
    auto settings = make_intrusive<ASTSetQuery>();
    settings->is_standalone = false;
    settings->changes.emplace_back("prefer_column_name_to_alias", Field(UInt64(1)));
    /// A `$sort` or a `$group` on a path of a document is a sort or a group on a `Dynamic` value,
    /// which the collections this endpoint creates are made of.
    settings->changes.emplace_back("allow_suspicious_types_in_order_by", Field(UInt64(1)));
    settings->changes.emplace_back("allow_suspicious_types_in_group_by", Field(UInt64(1)));
    /// A constant key of a `$group` - `{_id: 0}` or `{_id: 2}` - is a value to group by, never the
    /// position of a column of the select list.
    settings->changes.emplace_back("enable_positional_arguments", Field(UInt64(0)));
    /// `$divide` of two integers is a double in Mongo, whatever the setting of the user says about
    /// the `divide` of SQL it is translated into.
    settings->changes.emplace_back("sql_compatible_division_for_integers", Field(UInt64(0)));
    select->as<ASTSelectQuery &>().setExpression(ASTSelectQuery::Expression::SETTINGS, std::move(settings));

    node = std::move(select);
    return true;
}

}

}
