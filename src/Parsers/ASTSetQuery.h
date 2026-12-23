#pragma once

#include <Core/Names.h>
#include <Parsers/IAST.h>
#include <Common/SettingsChanges.h>
#include <Common/VectorWithMemoryTracking.h>

namespace Poco::JSON { class Object; }

namespace DB
{

constexpr char QUERY_PARAMETER_NAME_PREFIX[] = "param_";

/// The query parameter that is read as the whole text, not in the escaped format.
constexpr char REQUEST_BODY_QUERY_PARAMETER[] = "_request_body";

/// The SQL text hiding the value of a secret setting change, or `nullopt` when it carries no secret.
std::optional<String> renderSecretChangeValue(const SettingChange & change);

/// A string in the escaped format of `--param_<name>`: only backslash, tab and line feed are escaped.
String escapeQueryParameterString(std::string_view value);

/// The inverse of `escapeQueryParameterString`, or `nullopt` if `value` is not the result of it.
std::optional<String> tryUnescapeQueryParameterString(std::string_view value);

/// The value of query parameter `name` as `{name:String}` reads it, or `nullopt` if that reading stops before the end
/// of `value`. A broken escape at the end, which `{name:String}` rejects, is dropped.
std::optional<String> tryReadQueryParameterString(std::string_view name, std::string_view value);

/// The SQL text of the value of query parameter `name` in `query_parameters`, which `ParserSetQuery` reads back
/// as the same value, or `nullopt` if there is none. A limit of 0 is no limit.
std::optional<String> tryFormatQueryParameterValue(
    std::string_view name, std::string_view value, uint32_t max_parser_depth, uint32_t max_parser_backtracks);

/// `tryFormatQueryParameterValue` without parser limits, which throws `LOGICAL_ERROR` if there is no such text.
String formatQueryParameterValue(std::string_view name, std::string_view value);

/** SET query
  */
class ASTSetQuery : public IAST
{
public:
    /// If false, this AST is a part of another query, such as SELECT.
    bool is_standalone = true;

    SettingsChanges changes;
    /// settings that will be reset to default value
    Strings default_settings;
    /// Values are in the escaped format of `--param_<name>`.
    NameToNameVector query_parameters;

    /// `query_parameters` as a map: the last binding of a repeated name wins, as in `ReplaceQueryParameterVisitor`.
    NameToNameMap getQueryParametersMap() const;

    /** Get the text that identifies this element. */
    String getID(char) const override { return "Set"; }

    ASTPtr clone() const override { return make_intrusive<ASTSetQuery>(*this); }

    void updateTreeHashImpl(SipHash & hash_state, bool ignore_aliases) const override;

    bool hasSecretParts() const override;

    QueryKind getQueryKind() const override { return QueryKind::Set; }

    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    void appendColumnName(WriteBuffer & ostr) const override;
    void appendColumnNameWithoutAlias(WriteBuffer & ostr) const override { appendColumnName(ostr); }

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & format, FormatState &, FormatStateStacked) const override;
};

}
