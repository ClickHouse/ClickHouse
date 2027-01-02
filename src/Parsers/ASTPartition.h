#pragma once

#include <Parsers/IAST.h>
#include <optional>

namespace Poco::JSON { class Object; }

namespace DB
{

/// Either a (possibly compound) expression representing a partition value or a partition ID.
class ASTPartition : public IAST
{
public:
    const IAST * value{nullptr};
    std::optional<size_t> fields_count;

    const IAST * id{nullptr};
    bool all = false;

    String getID(char) const override;
    MutableASTPtr clone() const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    void setPartitionID(const ASTPtr & ast);
    void setPartitionValue(const ASTPtr & ast);

    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        f(&value, nullptr);
        f(&id, nullptr);
    }

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;
};

}
