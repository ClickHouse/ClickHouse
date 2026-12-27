#include <Access/AccessControl.h>
#include <Access/Common/AccessRightsElement.h>
#include <Access/Common/AccessType.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Parsers/IAST.h>
#include <Common/re2.h>
#include <Common/VectorWithMemoryTracking.h>
#include <unordered_map>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_COMPILE_REGEXP;
    extern const int INVALID_GRANT;
    extern const int LOGICAL_ERROR;
}

namespace
{
    void formatOptions(bool grant_option, bool is_partial_revoke, String & result)
    {
        if (is_partial_revoke)
        {
            if (grant_option)
                result.insert(0, "REVOKE GRANT OPTION ");
            else
                result.insert(0, "REVOKE ");
        }
        else
        {
            if (grant_option)
                result.insert(0, "GRANT ").append(" WITH GRANT OPTION");
            else
                result.insert(0, "GRANT ");
        }
    }

    void formatAccessFlagsWithColumns(const AccessRightsElement & element, String & result)
    {
        String columns_as_str;
        if (!element.anyColumn())
        {
            WriteBufferFromString buffer(columns_as_str);
            element.formatColumnNames(buffer);
        }

        auto keywords = element.access_flags.toKeywords();
        if (keywords.empty())
        {
            result += "USAGE";
            return;
        }

        bool need_comma = false;
        for (std::string_view keyword : keywords)
        {
            if (need_comma)
                result.append(", ");
            need_comma = true;
            result += keyword;
            result += columns_as_str;
        }
    }

    String toStringImpl(const AccessRightsElement & element, bool with_options)
    {
        String result;
        formatAccessFlagsWithColumns(element, result);
        result += " ";

        WriteBufferFromOwnString buffer;
        element.formatONClause(buffer);
        result += buffer.str();

        if (with_options)
            formatOptions(element.grant_option, element.is_partial_revoke, result);
        return result;
    }

    String toStringImpl(const AccessRightsElements & elements, bool with_options)
    {
        if (elements.empty())
            return with_options ? "GRANT USAGE ON *.*" : "USAGE ON *.*";

        String result;
        String part;

        for (size_t i = 0; i != elements.size(); ++i)
        {
            const auto & element = elements[i];

            if (!part.empty())
                part += ", ";
            formatAccessFlagsWithColumns(element, part);

            bool next_element_uses_same_table_and_options = false;
            if (i != elements.size() - 1)
            {
                const auto & next_element = elements[i + 1];
                if (element.sameDatabaseAndTableAndParameter(next_element) && element.sameOptions(next_element))
                {
                    next_element_uses_same_table_and_options = true;
                }
            }

            if (!next_element_uses_same_table_and_options)
            {
                part += " ";
                WriteBufferFromOwnString buffer;
                element.formatONClause(buffer);
                part += buffer.str();

                if (with_options)
                    formatOptions(element.grant_option, element.is_partial_revoke, part);
                if (result.empty())
                    result = std::move(part);
                else
                    result.append(", ").append(part);
                part.clear();
            }
        }

        return result;
    }
}

void AccessRightsElement::formatColumnNames(WriteBuffer & buffer) const
{
    buffer << "(";
    bool need_comma = false;
    for (const auto & column : columns)
    {
        if (std::exchange(need_comma, true))
            buffer << ", ";
        buffer << backQuoteIfNeed(column);
        if (wildcard)
            buffer << "*";
    }
    buffer << ")";
}

void AccessRightsElement::formatFilter(WriteBuffer & buffer) const
{
    buffer << "(" << backQuoteIfNeed(filter) << ")";
}

void AccessRightsElement::formatONClause(WriteBuffer & buffer, bool precise) const
{
    auto is_enabled_user_name_access_type = true;
    /// In precise mode the backward-compatibility rewrites below must not fire, so keep the toggle enabled
    /// regardless of the server configuration (see the declaration for the rationale).
    if (!precise)
    {
        if (const auto context = Context::getGlobalContextInstance())
        {
            const auto & access_control = context->getAccessControl();
            is_enabled_user_name_access_type = access_control.isEnabledUserNameAccessType();
        }
    }

    buffer << "ON ";
    if (isGlobalWithParameter())
    {
        /// Special check for backward compatibility.
        /// If `enable_user_name_access_type` is set to false, we will dump `GRANT CREATE USER ON *` as `GRANT CREATE USER ON *.*`.
        /// This will allow us to run old replicas in the same cluster.
        if (access_flags.getParameterType() == AccessFlags::USER_NAME
            && !is_enabled_user_name_access_type)
        {
            if (!anyParameter())
                LOG_WARNING(getLogger("AccessRightsElement"),
                    "Converting {} to *.* because the setting `enable_user_name_access_type` is `false`. "
                    "Consider turning this setting on, if your cluster contains no replicas older than 25.1",
                    parameter);

            buffer << "*.*";
        }
        else
        {
            if (anyParameter())
                buffer << "*";
            else
            {
                buffer << backQuoteIfNeed(parameter);
                if (wildcard)
                    buffer << "*";
                else
                {
                    if (hasFilter())
                        formatFilter(buffer);
                }
            }
        }
    }
    else if (anyDatabase())
        buffer << "*.*";
    else if (!table.empty())
    {
        if (!database.empty())
            buffer << backQuoteIfNeed(database) << ".";

        buffer << backQuoteIfNeed(table);

        if (columns.empty() && wildcard)
            buffer << "*";
    }
    else if (!database.empty())
    {
        buffer << backQuoteIfNeed(database);

        if (wildcard)
            buffer << "*";

        buffer << ".*";
    }
    else
    {
        buffer << "*";
    }
}


AccessRightsElement::AccessRightsElement(AccessFlags access_flags_, std::string_view database_)
    : access_flags(access_flags_), database(database_), parameter(database_)
{
}

AccessRightsElement::AccessRightsElement(AccessFlags access_flags_, std::string_view database_, std::string_view table_)
    : access_flags(access_flags_), database(database_), table(table_)
{
}

AccessRightsElement::AccessRightsElement(
    AccessFlags access_flags_, std::string_view database_, std::string_view table_, std::string_view column_)
    : access_flags(access_flags_)
    , database(database_)
    , table(table_)
    , columns({String{column_}})
{
}

AccessRightsElement::AccessRightsElement(
    AccessFlags access_flags_,
    std::string_view database_,
    std::string_view table_,
    const std::vector<std::string_view> & columns_)
    : access_flags(access_flags_), database(database_), table(table_)
{
    columns.resize(columns_.size());
    for (size_t i = 0; i != columns_.size(); ++i)
        columns[i] = String{columns_[i]};
}

AccessRightsElement::AccessRightsElement(
    AccessFlags access_flags_, std::string_view database_, std::string_view table_, const Strings & columns_)
    : access_flags(access_flags_)
    , database(database_)
    , table(table_)
    , columns(columns_)
{
}

AccessFlags AccessRightsElement::getGrantableFlags() const
{
    if (isGlobalWithParameter() && !anyParameter())
        return access_flags & AccessFlags::allFlagsGrantableOnGlobalWithParameterLevel();
    else if (!anyColumn())
        return access_flags & AccessFlags::allFlagsGrantableOnColumnLevel();
    else if (!anyTable())
        return access_flags & AccessFlags::allFlagsGrantableOnTableLevel();
    else if (!anyDatabase())
        return access_flags & AccessFlags::allFlagsGrantableOnDatabaseLevel();
    else
        return access_flags & AccessFlags::allFlagsGrantableOnGlobalLevel();
}

void AccessRightsElement::throwIfNotGrantable() const
{
    if (empty())
        return;
    auto grantable_flags = getGrantableFlags();
    if (grantable_flags)
    {
        if (!anyColumn() && (anyTable() || anyDatabase()))
        {
            // Specifying specific columns with a wildcard for a database/table is grammatically valid, but not logically valid
            throw Exception(ErrorCodes::INVALID_GRANT, "{} on wildcards cannot be granted on the column level", access_flags.toString());
        }
        return;
    }

    if (!anyColumn())
        throw Exception(ErrorCodes::INVALID_GRANT, "{} cannot be granted on the column level", access_flags.toString());
    if (!anyTable())
        throw Exception(ErrorCodes::INVALID_GRANT, "{} cannot be granted on the table level", access_flags.toString());
    if (!anyDatabase())
        throw Exception(ErrorCodes::INVALID_GRANT, "{} cannot be granted on the database level", access_flags.toString());
    if (!anyParameter())
        throw Exception(ErrorCodes::INVALID_GRANT, "{} cannot be granted on the global with parameter level", access_flags.toString());

    throw Exception(ErrorCodes::INVALID_GRANT, "{} cannot be granted", access_flags.toString());
}

void AccessRightsElement::eraseNotGrantable()
{
    access_flags = getGrantableFlags();
}

void AccessRightsElement::replaceEmptyDatabase(const String & current_database)
{
    if (isEmptyDatabase())
        database = current_database;
}

void AccessRightsElement::replaceDeprecated()
{
    if (!access_flags)
        return;

    if (access_flags.toAccessTypes().size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "replaceDeprecated() was called on an access element with multiple access flags: {}", access_flags.toString());

    static const auto deprecated_source_types = [] {
        std::unordered_map<AccessType, String> result;
        #define ADD_DEPRECATED_SOURCE_TYPE(name, alias) \
            result.emplace(AccessType::name, String{AccessTypeObjects::toStringSource(AccessTypeObjects::Source::name)});
        APPLY_FOR_SOURCE(ADD_DEPRECATED_SOURCE_TYPE)
        #undef ADD_DEPRECATED_SOURCE_TYPE
        return result;
    }();

    const auto current_access_type = access_flags.toAccessTypes()[0];
    if (auto it = deprecated_source_types.find(current_access_type); it != deprecated_source_types.end())
    {
        if (!anyDatabase())
            /// This will leave statements like `REVOKE S3 ON system.*` untouched
            /// These statements will be deleted afterwards with `eraseNotGrantable()`
            return;
        access_flags = AccessType::READ | AccessType::WRITE;
        /// Spelled like `READ ON <source>` is parsed (`unifySource`), e.g. `ARROW_FLIGHT`, not `ARROW FLIGHT`.
        parameter = it->second;
    }
    else if (current_access_type == AccessType::SOURCES)
    {
        access_flags = AccessType::READ | AccessType::WRITE;
    }
}

void AccessRightsElement::makeBackwardCompatible()
{
    static const auto string_to_accessType = [] {
        std::unordered_map<std::string, AccessType> result;
        /// Insert both the spaced form (e.g. "ARROW FLIGHT" from replaceDeprecated())
        /// and the canonical form (e.g. "ARROW_FLIGHT" from unifySource() in the parser).
        #define ADD_BACKWARD_COMPAT_SOURCE(name, alias) \
            result.emplace(DB::toString(AccessType::name), AccessType::name); \
            result.emplace(#name, AccessType::name);
        APPLY_FOR_SOURCE(ADD_BACKWARD_COMPAT_SOURCE)
        #undef ADD_BACKWARD_COMPAT_SOURCE
        return result;
    }();

    auto is_enabled_read_write_grants = false;
    if (const auto context = Context::getGlobalContextInstance())
    {
        const auto & access_control = context->getAccessControl();
        is_enabled_read_write_grants = access_control.isEnabledReadWriteGrants();
    }

    if (!is_enabled_read_write_grants)
    {
        /// Only collapse bidirectional READ|WRITE to the deprecated form.
        /// Collapsing a unidirectional READ or WRITE would cause replaceDeprecated() to
        /// widen it back to READ|WRITE on the next deserialization, losing the granularity.
        /// A grant with a filter (e.g. `READ, WRITE ON FILE('allowed/.*')`) is never collapsed either:
        /// the deprecated form has no place for the filter, so collapsing it would widen the grant to the whole source.
        if (access_flags == (AccessType::READ | AccessType::WRITE) && !hasFilter())
        {
            if (anyParameter())
            {
                access_flags = AccessType::SOURCES;
            }
            else
            {
                auto it = string_to_accessType.find(parameter);
                if (it != string_to_accessType.end())
                {
                    access_flags = it->second;
                    parameter.clear();
                }
            }
        }
    }
}

String AccessRightsElement::toString() const { return toStringImpl(*this, true); }
String AccessRightsElement::toStringWithoutOptions() const { return toStringImpl(*this, false); }

bool AccessRightsElements::empty() const { return std::all_of(begin(), end(), [](const AccessRightsElement & e) { return e.empty(); }); }

bool AccessRightsElements::sameDatabaseAndTableAndParameter() const
{
    return (size() < 2) || std::all_of(std::next(begin()), end(), [this](const AccessRightsElement & e) { return e.sameDatabaseAndTableAndParameter(front()); });
}

bool AccessRightsElements::sameDatabaseAndTable() const
{
    return (size() < 2) || std::all_of(std::next(begin()), end(), [this](const AccessRightsElement & e) { return e.sameDatabaseAndTable(front()); });
}

bool AccessRightsElements::sameOptions() const
{
    return (size() < 2) || std::all_of(std::next(begin()), end(), [this](const AccessRightsElement & e) { return e.sameOptions(front()); });
}

void AccessRightsElement::throwIfFilterIsNotCompilable() const
{
    if (!hasFilter())
        return;

    re2::RE2::Options options;
    options.set_log_errors(false);
    if (const re2::RE2 compiled(filter, options); !compiled.ok())
        throw Exception(
            ErrorCodes::CANNOT_COMPILE_REGEXP, "The pattern '{}' cannot be compiled: {}", filter, compiled.error());
}

void AccessRightsElements::throwIfNotGrantable() const
{
    for (const auto & element : *this)
        element.throwIfNotGrantable();
}

void AccessRightsElements::throwIfFilterIsNotCompilable() const
{
    for (const auto & element : *this)
        element.throwIfFilterIsNotCompilable();
}

void AccessRightsElements::eraseNotGrantable()
{
    std::erase_if(*this, [](AccessRightsElement & element)
    {
        element.eraseNotGrantable();
        return element.empty();
    });
}

void AccessRightsElements::replaceDeprecated()
{
    for (auto & element : *this)
        element.replaceDeprecated();
}

void AccessRightsElements::replaceEmptyDatabase(const String & current_database)
{
    for (auto & element : *this)
        element.replaceEmptyDatabase(current_database);
}

String AccessRightsElements::toString() const { return toStringImpl(*this, true); }
String AccessRightsElements::toStringWithoutOptions() const { return toStringImpl(*this, false); }

namespace
{
    /// The parser splits `GRANT READ, WRITE ON FILE` into two elements (one `READ`, one `WRITE`) on the same source,
    /// and the elements of a statement such as `GRANT READ ON FILE, SELECT ON db.t, WRITE ON FILE` are not even adjacent.
    /// `makeBackwardCompatible` only collapses the combined `READ|WRITE` form, so unless these elements are merged first
    /// they are emitted in the modern syntax (`READ, WRITE ON FILE`) instead of the backward-compatible deprecated form
    /// (`FILE ON *.*`) that older replicas understand.
    ///
    /// For each unidirectional `READ` or `WRITE` element, find the complementary element with the same target later in
    /// the list and merge it into the first one. The search stops at the first other element on the same source, so
    /// that a grant is never moved across another grant or partial revoke of the same source.
    AccessRightsElements mergeReadWriteSiblings(const AccessRightsElements & elements)
    {
        static const AccessFlags read_flags = AccessFlags(AccessType::READ);
        static const AccessFlags write_flags = AccessFlags(AccessType::WRITE);

        auto same_target = [](const AccessRightsElement & lhs, const AccessRightsElement & rhs)
        {
            return (lhs.parameter == rhs.parameter) && (lhs.database == rhs.database)
                && (lhs.table == rhs.table) && (lhs.columns == rhs.columns)
                && (lhs.filter == rhs.filter) && (lhs.wildcard == rhs.wildcard)
                && (lhs.default_database == rhs.default_database)
                && (lhs.grant_option == rhs.grant_option)
                && (lhs.is_partial_revoke == rhs.is_partial_revoke);
        };

        AccessRightsElements result;
        result.reserve(elements.size());
        VectorWithMemoryTracking<UInt8> consumed(elements.size(), 0);

        for (size_t i = 0; i != elements.size(); ++i)
        {
            if (consumed[i])
                continue;

            AccessRightsElement element = elements[i];
            const bool is_read = element.access_flags == read_flags;
            const bool is_write = element.access_flags == write_flags;

            if ((is_read || is_write) && element.isGlobalWithParameter())
            {
                const AccessFlags & complementary_flags = is_read ? write_flags : read_flags;
                for (size_t j = i + 1; j != elements.size(); ++j)
                {
                    if (consumed[j])
                        continue;

                    const auto & other = elements[j];
                    if (!other.isGlobalWithParameter() || other.parameter != element.parameter)
                        continue;

                    if (other.access_flags == complementary_flags && same_target(element, other))
                    {
                        element.access_flags = read_flags | write_flags;
                        consumed[j] = 1;
                    }
                    break;
                }
            }

            result.push_back(std::move(element));
        }

        return result;
    }
}

void AccessRightsElements::formatElementsWithoutOptions(WriteBuffer & buffer, bool precise) const
{
    /// Merging only serves the backward-compatible form; the precise form renders the elements as they are.
    AccessRightsElements merged_storage;
    if (!precise)
        merged_storage = mergeReadWriteSiblings(*this);
    const AccessRightsElements & merged = precise ? *this : merged_storage;

    bool no_output = true;
    /// Track which access flags have already been output within the current group
    /// to avoid duplicate keywords after backward-compatible conversion
    /// (e.g., READ ON FILE and WRITE ON FILE both become FILE after makeBackwardCompatible).
    AccessFlags group_flags;

    for (size_t i = 0; i != merged.size(); ++i)
    {
        auto element = merged[i];
        /// The backward-compatibility conversion widens grants (see `formatONClause`); skip it in precise mode.
        if (!precise)
            element.makeBackwardCompatible();

        auto keywords = element.access_flags.toKeywords();
        if (keywords.empty() || (!element.anyColumn() && element.columns.empty()))
            continue;

        /// Deduplicate keywords only for table-wide grants (anyColumn()).
        /// Column-scoped grants (e.g., SELECT(a), SELECT(b)) must output each
        /// keyword+column combination even when the access flag is the same.
        auto output_keywords = keywords;
        if (element.anyColumn())
        {
            output_keywords = (element.access_flags - group_flags).toKeywords();
            group_flags |= element.access_flags;
        }

        for (const auto & keyword : output_keywords)
        {
            if (!std::exchange(no_output, false))
                buffer << ", ";

            buffer << keyword;
            if (!element.anyColumn())
                element.formatColumnNames(buffer);
        }

        bool next_element_on_same_db_and_table = false;
        if (i != merged.size() - 1)
        {
            /// Compare backward-compatible versions of both elements so that
            /// the parameter field (cleared by makeBackwardCompatible) matches on both sides.
            auto next_element = merged[i + 1];
            if (!precise)
                next_element.makeBackwardCompatible();
            if (element.sameDatabaseAndTableAndParameter(next_element))
            {
                next_element_on_same_db_and_table = true;
            }
        }

        if (!next_element_on_same_db_and_table)
        {
            buffer << " ";
            element.formatONClause(buffer, precise);
            group_flags = {};
        }
    }

    if (no_output)
        buffer << "USAGE ON " << "*.*";
}

String AccessRightsElements::toStringPrecise() const
{
    WriteBufferFromOwnString buffer;
    formatElementsWithoutOptions(buffer, /*precise=*/true);
    return buffer.str();
}

}
