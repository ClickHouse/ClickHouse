#pragma once

#include <Core/Names.h>
#include <Parsers/IAST.h>
#include <Common/SettingsChanges.h>
#include <Common/VectorWithMemoryTracking.h>

namespace Poco::JSON { class Object; }

namespace DB
{

constexpr char QUERY_PARAMETER_NAME_PREFIX[] = "param_";

/// The SQL text hiding the value of a secret setting change, or `nullopt` when it carries no secret.
std::optional<String> renderSecretChangeValue(const SettingChange & change);

/// Prints the text that hides the value of a secret setting change and returns true, or prints nothing and returns false
/// when `format` shows secrets or the change carries none.
bool formatHiddenChangeValue(const SettingChange & change, const IAST::FormatSettings & format, WriteBuffer & ostr);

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
