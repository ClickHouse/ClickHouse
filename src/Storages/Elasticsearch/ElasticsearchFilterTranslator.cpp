#include <algorithm>
#include <Core/Range.h>
#include <Storages/Elasticsearch/ElasticsearchFieldCatalog.h>
#include <Storages/Elasticsearch/ElasticsearchFilterTranslator.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Interpreters/ActionsDAG.h>
#include <Poco/JSON/Array.h>
#include <Functions/IFunction.h>

namespace DB
{

namespace
{

struct TranslatedConjunct
{
    enum class Status
    {
        NotAvailable = 0,
        Exact = 1,
        Superset = 2,
    };

    Status status{};
    Poco::JSON::Object::Ptr translation = nullptr;
};

TranslatedConjunct translate(const ActionsDAG::Node * node, const ElasticsearchFieldCatalog & catalog);

TranslatedConjunct translateAnd(const ActionsDAG::Node * node, const ElasticsearchFieldCatalog & catalog)
{
    auto status = TranslatedConjunct::Status::NotAvailable;
    bool has_skipped_child = false;
    Poco::JSON::Object::Ptr first_translation;
    Poco::JSON::Array::Ptr array_of_conditions;

    for (const auto * child : node->children)
    {
        auto translated_child = translate(child, catalog);

        if (translated_child.status == TranslatedConjunct::Status::NotAvailable)
        {
            has_skipped_child = true;
            continue;
        }

        status = std::max(status, translated_child.status);

        if (!first_translation)
        {
            first_translation = translated_child.translation;
            continue;
        }

        if (!array_of_conditions)
        {
            array_of_conditions = new Poco::JSON::Array;
            array_of_conditions->add(first_translation);
        }
        array_of_conditions->add(translated_child.translation);
    }

    if (!first_translation)
        return {.status = TranslatedConjunct::Status::NotAvailable};

    if (has_skipped_child)
        status = TranslatedConjunct::Status::Superset;

    if (!array_of_conditions)
        return {.status = status, .translation = first_translation};

    Poco::JSON::Object::Ptr bool_query = new Poco::JSON::Object;
    bool_query->set("filter", array_of_conditions);
    Poco::JSON::Object::Ptr translation = new Poco::JSON::Object;
    translation->set("bool", bool_query);
    return {.status = status, .translation = translation};
}

TranslatedConjunct translateOr(const ActionsDAG::Node * node, const ElasticsearchFieldCatalog & catalog)
{
    auto status = TranslatedConjunct::Status::NotAvailable;
    Poco::JSON::Object::Ptr first_translation;
    Poco::JSON::Array::Ptr array_of_conditions;

    for (const auto * child : node->children)
    {
        auto translated_child = translate(child, catalog);

        if (translated_child.status == TranslatedConjunct::Status::NotAvailable)
            return {.status = TranslatedConjunct::Status::NotAvailable};

        status = std::max(status, translated_child.status);

        if (!first_translation)
        {
            first_translation = translated_child.translation;
            continue;
        }

        if (!array_of_conditions)
        {
            array_of_conditions = new Poco::JSON::Array;
            array_of_conditions->add(first_translation);
        }
        array_of_conditions->add(translated_child.translation);
    }

    if (!array_of_conditions)
        return {.status = status, .translation = first_translation};

    Poco::JSON::Object::Ptr bool_query = new Poco::JSON::Object;
    bool_query->set("should", array_of_conditions);
    bool_query->set("minimum_should_match", 1);
    Poco::JSON::Object::Ptr translation = new Poco::JSON::Object;
    translation->set("bool", bool_query);

    return {.status = status, .translation = translation};
}

enum class CompareOp
{
    Equal = 0,
    Less = 1,
    Greater = 2,
    LessOrEqual = 3,
    GreaterOrEqual = 4,
};

struct ComparisonAtom
{
    CompareOp op{};
    ColumnWithTypeAndName constant;
};

struct InSetAtom
{
    ColumnWithTypeAndName values;
};

struct IsNotNullAtom {}; 

struct FieldRef
{
    String source_path;
    DataTypePtr type;
    bool missing_is_default;
};

struct CanonicalAtom
{
    FieldRef ref_field;
    std::variant<ComparisonAtom, InSetAtom, IsNotNullAtom> predicate;
};

TranslatedConjunct translateAtom(const ActionsDAG::Node * node, const ElasticsearchFieldCatalog & catalog)
{
    /// 1. Get canonical atom structure
    ///     - get the operation name
    ///         Comparison
    ///         In
    ///         isNotNull
    ///     - Otherwise return NotAllowed
    /// 2. For the comparison -- get the concrete comparison operator
    ///     - find the field, and find the column
    ///     - in case comparison is made between Input and Column -> return NotAllowed
    /// 3. Parse the path for the input column
    ///     - get the path without document prefix
    ///     - get the type to which we are casting our input
    ///     - different cases for filling missing_is_default
    /// 4. Compare the type in ClickHouse and in Elastic
    ///     - we can prefill the matrix that explains how to compare the type in clickhouse and in elastic, and which operations are allowed
    ///     - if something doesn't match -- NotAllowed
    /// 5. Take the constant -- column in the comparison 
    ///     which comparisons should be done??
    /// 6.
}

TranslatedConjunct translate(const ActionsDAG::Node * node, const ElasticsearchFieldCatalog & catalog)
{
    if (node->type != ActionsDAG::ActionType::FUNCTION)
        return {.status = TranslatedConjunct::Status::NotAvailable};

    auto name = node->function_base->getName();

    if (name == "not" || name == "indexHint")
        return {.status = TranslatedConjunct::Status::NotAvailable};

    if (name == "and")
        return translateAnd(node, catalog);

    if (name == "or")
        return translateOr(node, catalog);

    return translateAtom(node, catalog);
}

}

Poco::JSON::Array::Ptr translateFilter(const ActionsDAG & filter_actions_dag, const ElasticsearchFieldCatalog & catalog, const ContextPtr & context)
{
    Poco::JSON::Array::Ptr array_of_conditions;
    /// 1. Push down negation in ActionsDag
    ActionsDAGWithInversionPushDown filter_with_pushed_negations(filter_actions_dag.getOutputs().front(), context, /* boolean_context */ true);

    if (!filter_with_pushed_negations.predicate)
        return array_of_conditions;

    /// 2. Separate ActionsDag into conjuncts
    auto conjuncts = ActionsDAG::extractConjunctionAtoms(filter_with_pushed_negations.predicate);
    /// 3. Walk every conjunct recursively
    for (const auto & conjunct : conjuncts)
    {
        auto translated_conjunct = translate(conjunct, catalog);

        if (translated_conjunct.status != TranslatedConjunct::Status::NotAvailable)
        {
            if (!translated_conjunct.translation)
                array_of_conditions = new Poco::JSON::Array;

            array_of_conditions->add(translated_conjunct.translation);
        }
    }

}
}
