#pragma once

#include <Parsers/IParserBase.h>
#include <Common/MapWithMemoryTracking.h>


namespace DB
{

/// Whether the SELECT of an INSERT ... SELECT reads inline data through the `input` table function.
/// Only in that case does an INSERT with a SELECT carry inline data following the FORMAT clause.
bool selectReadsInlineDataViaInputFunction(const ASTPtr & ast);

/** Cases:
  *
  * Normal case:
  * INSERT INTO [db.]table (c1, c2, c3) VALUES (v11, v12, v13), (v21, v22, v23), ...
  * INSERT INTO [db.]table VALUES (v11, v12, v13), (v21, v22, v23), ...
  *
  * Insert of data in an arbitrary format.
  * The data itself comes after LF(line feed), if it exists, or after all the whitespace characters, otherwise.
  * INSERT INTO [db.]table (c1, c2, c3) FORMAT format \n ...
  * INSERT INTO [db.]table FORMAT format \n ...
  *
  * Insert the result of the SELECT query.
  * INSERT INTO [db.]table (c1, c2, c3) SELECT ...
  * INSERT INTO [db.]table SELECT ...
  */
class ParserInsertQuery : public IParserBase
{
private:
    const char * end;
    bool allow_settings_after_format_in_insert;

    [[nodiscard]] const char * getName() const override { return "INSERT query"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
public:
    explicit ParserInsertQuery(const char * end_, bool allow_settings_after_format_in_insert_)
        : end(end_)
        , allow_settings_after_format_in_insert(allow_settings_after_format_in_insert_)
    {}

    [[nodiscard]] MapWithMemoryTracking<String, Documentation> getDocumentation() const override;
};

/** Insert accepts an identifier and an asterisk with variants.
  */
class ParserInsertElement : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "insert element"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

}
