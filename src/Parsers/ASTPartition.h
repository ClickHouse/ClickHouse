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
    IAST * value{nullptr};
    std::optional<size_t> fields_count;

    IAST * id{nullptr};
    bool all = false;

    String getID(char) const override;
    ASTPtr clone() const override;
    void writeJSON(WriteBuffer & out) const override;
    void readJSON(const Poco::JSON::Object & json) override;

    void setPartitionID(const ASTPtr & ast);
    void setPartitionValue(const ASTPtr & ast);

    /// A copy for consumers that evaluate the selectors as ordinary expressions.
    ASTPtr getValueWithResolvedNumbers() const;
    static void resolveNumberLiterals(IAST & ast);

    void forEachPointerToChild(std::function<void(IAST **, boost::intrusive_ptr<IAST> *)> f) override
    {
        f(&value, nullptr);
        f(&id, nullptr);
    }

protected:
    void formatImpl(WriteBuffer & ostr, const FormatSettings & settings, FormatState & state, FormatStateStacked frame) const override;
};

}
