#pragma once

#include <Parsers/IAST.h>

#include <map>
#include <Common/MapWithMemoryTracking.h>

namespace Poco::JSON { class Object; }

namespace DB
{

class ASTColumns;
class ASTCreateQuery;
class ASTIdentifier;
class ASTStorage;

/// Storage and column overrides for a single table, for example:
///
///   TABLE OVERRIDE `foo` (PARTITION BY toYYYYMM(`createtime`))
///
class ASTTableOverride : public IAST
{
public:
    String table_name;
    const ASTColumns * columns = nullptr;
    const ASTStorage * storage = nullptr;
    bool is_standalone = true;
    String getID(char) const override { return "TableOverride " + table_name; }
    MutableASTPtr clone() const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(reinterpret_cast<const IAST **>(&columns), nullptr);
        f(reinterpret_cast<const IAST **>(&storage), nullptr);
    }

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;
};

/// List of table overrides, for example:
///
///   TABLE OVERRIDE `foo` (PARTITION BY toYYYYMM(`createtime`)),
///   TABLE OVERRIDE `bar` (SAMPLE BY `id`)
///
class ASTTableOverrideList : public IAST
{
public:
    String getID(char) const override { return "TableOverrideList"; }
    MutableASTPtr clone() const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;
    void setTableOverride(const String & name, ASTPtr ast);
    void removeTableOverride(const String & name);
    ASTPtr tryGetTableOverride(const String & name) const;
    bool hasOverride(const String & name) const;

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;

private:
    MapWithMemoryTracking<String, size_t> positions;
};

}
