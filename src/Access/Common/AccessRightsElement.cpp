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
#include <algorithm>
#include <unordered_set>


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

    bool isScopeFreeSelfAuthentication(const AccessRightsElement & element)
    {
        return element.access_flags == AccessFlags{AccessType::ALTER_USER_SELF_AUTHENTICATION}
            && element.anyDatabase() && element.anyParameter() && element.anyColumn()
            && !element.hasFilter() && !element.wildcard;
    }

    const AccessRightsElements & orderForFormatting(const AccessRightsElements & elements, AccessRightsElements & ordered)
    {
        const auto has_scope = [](const auto & element)
        {
            return !isScopeFreeSelfAuthentication(element);
        };
        if (std::is_partitioned(elements.begin(), elements.end(), has_scope))
            return elements; /// NOLINT(bugprone-return-const-ref-from-parameter)

        ordered = elements;
        /// A scope-free entry before a scoped group would be parsed as sharing the following `ON`.
        /// Keep other entries in their original order and leave the actual rights unchanged.
        std::stable_partition(ordered.begin(), ordered.end(), has_scope);
        return ordered;
    }

    void formatScope(const AccessRightsElement & element, const AccessFlags & group_flags, WriteBuffer & buffer, bool precise = false)
    {
        /// Only a standalone global self-service leaf omits `ON`; mixed groups keep their scope.
        if (isScopeFreeSelfAuthentication(element) && group_flags == element.access_flags)
            return;

        buffer << " ";
        element.formatONClause(buffer, precise);
    }

    String toStringImpl(const AccessRightsElement & element, bool with_options)
    {
        String result;
        formatAccessFlagsWithColumns(element, result);
        WriteBufferFromOwnString buffer;
        formatScope(element, element.access_flags, buffer);
        result += buffer.str();

        if (with_options)
            formatOptions(element.grant_option, element.is_partial_revoke, result);
        return result;
    }

    String toStringImpl(const AccessRightsElements & input_elements, bool with_options)
    {
        AccessRightsElements ordered;
        const auto & elements = orderForFormatting(input_elements, ordered);
        if (elements.empty())
            return with_options ? "GRANT USAGE ON *.*" : "USAGE ON *.*";

        String result;
        String part;
        AccessFlags group_flags;

        for (size_t i = 0; i != elements.size(); ++i)
        {
            const auto & element = elements[i];

            if (!part.empty())
                part += ", ";
            formatAccessFlagsWithColumns(element, part);
            group_flags |= element.access_flags;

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
                WriteBufferFromOwnString buffer;
                formatScope(element, group_flags, buffer);
                part += buffer.str();
                group_flags = {};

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
    auto is_enabled_read_write_grants = true;
    /// In precise mode the backward-compatibility rewrites below must not fire, so keep both toggles enabled
    /// regardless of the server configuration (see the declaration for the rationale).
    if (!precise)
    {
        if (const auto context = Context::getGlobalContextInstance())
        {
            const auto & access_control = context->getAccessControl();
            is_enabled_user_name_access_type = access_control.isEnabledUserNameAccessType();
            is_enabled_read_write_grants = access_control.isEnabledReadWriteGrants();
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
                    if (hasFilter() && is_enabled_read_write_grants)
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
        std::unordered_set<AccessType> result;
        #define ADD_DEPRECATED_SOURCE_TYPE(name, alias) result.insert(AccessType::name);
        APPLY_FOR_SOURCE(ADD_DEPRECATED_SOURCE_TYPE)
        #undef ADD_DEPRECATED_SOURCE_TYPE
        return result;
    }();

    const auto current_access_type = access_flags.toAccessTypes()[0];
    if (deprecated_source_types.contains(current_access_type))
    {
        if (!anyDatabase())
            /// This will leave statements like `REVOKE S3 ON system.*` untouched
            /// These statements will be deleted afterwards with `eraseNotGrantable()`
            return;
        access_flags = AccessType::READ | AccessType::WRITE;
        parameter = DB::toString(current_access_type);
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
        if (access_flags == AccessType::READ || access_flags == AccessType::WRITE || access_flags == (AccessType::READ | AccessType::WRITE))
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

void AccessRightsElements::formatElementsWithoutOptions(WriteBuffer & buffer, bool precise) const
{
    AccessRightsElements ordered;
    const auto & elements = orderForFormatting(*this, ordered);
    bool no_output = true;
    /// Track which access flags have already been output within the current group
    /// to avoid duplicate keywords after backward-compatible conversion
    /// (e.g., READ ON FILE and WRITE ON FILE both become FILE after makeBackwardCompatible).
    AccessFlags group_flags;
    AccessFlags scope_flags;

    for (size_t i = 0; i != elements.size(); ++i)
    {
        auto element = elements[i];
        /// The backward-compatibility conversion widens grants (see `formatONClause`); skip it in precise mode.
        if (!precise)
            element.makeBackwardCompatible();

        auto keywords = element.access_flags.toKeywords();
        if (keywords.empty() || (!element.anyColumn() && element.columns.empty()))
            continue;
        scope_flags |= element.access_flags;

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
        if (i != elements.size() - 1)
        {
            /// Compare backward-compatible versions of both elements so that
            /// the parameter field (cleared by makeBackwardCompatible) matches on both sides.
            auto next_element = elements[i + 1];
            if (!precise)
                next_element.makeBackwardCompatible();
            if (element.sameDatabaseAndTableAndParameter(next_element))
            {
                next_element_on_same_db_and_table = true;
            }
        }

        if (!next_element_on_same_db_and_table)
        {
            formatScope(element, scope_flags, buffer, precise);
            group_flags = {};
            scope_flags = {};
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
