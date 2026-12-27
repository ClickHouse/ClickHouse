#pragma once

#include <Parsers/IAST.h>
#include <Parsers/IParserBase.h>
#include <Parsers/CommonParsers.h>
#include <unordered_map>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

namespace MySQLParser
{

struct OptionDescribe
{
    const char * usage_name;
    String option_name;
    std::shared_ptr<IParser> value_parser;

    OptionDescribe(const char * usage_name_, const String & option_name_, const std::shared_ptr<IParser> & value_parser_)
        :usage_name(usage_name_), option_name(option_name_), value_parser(value_parser_)
    {
    }
};

class ASTDeclareOptions : public IAST
{
public:
    UnorderedMapWithMemoryTracking<String, ASTPtr> changes;

    MutableASTPtr clone() const override;

    String getID(char /*delimiter*/) const override { return "options declaration"; }

protected:
    void formatImpl(WriteBuffer & /*ostr*/, const FormatSettings & /*settings*/, FormatState & /*state*/, FormatStateStacked /*frame*/) const override
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method formatImpl is not supported by MySQLParser::ASTDeclareOptions.");
    }

    void forEachPointerToChild(std::function<void(const IAST **, ASTPtr *)> f) override
    {
        for (auto & [_, value] : changes)
            f(nullptr, &value);
    }
};

class ParserAlwaysTrue : public IParserBase
{
public:
    [[nodiscard]] const char * getName() const override { return "always true"; }

    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

class ParserAlwaysFalse : public IParserBase
{
public:
    [[nodiscard]] const char * getName() const override { return "always false"; }

    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/// identifier, string literal, binary keyword
struct ParserCharsetOrCollateName : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "charset or collate name"; }

    bool parseImpl(Pos & pos, ASTPtr & node, Expected &) override;
};

template <bool recursive>
class ParserDeclareOptionImpl : public IParserBase
{
protected:
    VectorWithMemoryTracking<OptionDescribe> options_collection;

    [[nodiscard]] const char * getName() const override { return "option declaration"; }

    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
public:
    explicit ParserDeclareOptionImpl(const VectorWithMemoryTracking<OptionDescribe> & options_collection_) : options_collection(options_collection_) {}
};

using ParserDeclareOption = ParserDeclareOptionImpl<false>;
using ParserDeclareOptions = ParserDeclareOptionImpl<true>;

}


}
