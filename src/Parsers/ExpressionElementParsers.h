#pragma once

#include <Core/Field.h>
#include <Core/MultiEnum.h>
#include <Parsers/IParserBase.h>

#include <optional>
#include <string_view>
#include <Common/MapWithMemoryTracking.h>


namespace DB
{

class ASTLiteral;
class ASTWithAlias;

/** The SELECT or EXPLAIN subquery, in parentheses.
  */
class ParserSubquery : public IParserBase
{
public:
    [[nodiscard]] bool startsWithValidSelectOrExplain() const { return starts_with_valid_select_or_explain; }

protected:
    [[nodiscard]] const char * getName() const override { return "SELECT or EXPLAIN subquery"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;

private:
    bool parseSubquery(Pos & pos, ASTPtr & node, Expected & expected);

    bool starts_with_valid_select_or_explain = false;
};


/** An identifier, for example, x_yz123 or `something special`
  * If allow_query_parameter_ = true, also parses substitutions in form {name:Identifier}
  */
class ParserIdentifier : public IParserBase
{
public:
    explicit ParserIdentifier(bool allow_query_parameter_ = false, Highlight highlight_type_ = Highlight::identifier)
        : allow_query_parameter(allow_query_parameter_)
        , highlight_type(highlight_type_)
    {
    }
    [[nodiscard]] Highlight highlight() const override { return highlight_type; }

protected:
    [[nodiscard]] const char * getName() const override { return "identifier"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
    bool allow_query_parameter;
    Highlight highlight_type;
};


/** An identifier for tables written as string literal, for example, 'mytable.avro'
  */
class ParserTableAsStringLiteralIdentifier : public IParserBase
{
public:
    explicit ParserTableAsStringLiteralIdentifier() = default;

protected:
    [[nodiscard]] const char * getName() const override { return "string literal table identifier"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
    [[nodiscard]] Highlight highlight() const override { return Highlight::identifier; }
};


/** An identifier, possibly containing a dot, for example, x_yz123 or `something special` or Hits.EventTime,
 *  possibly with UUID clause like `db name`.`table name` UUID 'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx'.
 *  There is also special delimiters `.:`, `.^` and `.@` for JSON type subcolumns. In case of special delimiter
 *  the next identifier part after it will include special delimiter and be back quoted always: json.a.b.:UInt32 -> ['json', 'a', 'b', ':`UInt32`'].
 *  It's needed to distinguish identifiers json.a.b.:UInt32 and json.a.b.`:UInt32`.
 *  There is also a special syntax sugar for reading JSON subcolumns of type Array(JSON): json.a.b[][].c -> json.a.b.:Array(Array(JSON)).c
  */
class ParserCompoundIdentifier : public IParserBase
{
public:
    struct Options
    {
        bool table_name = false;             /// build `ASTTableIdentifier`, `db.ns.t` is read as (`db`, `ns.t`); implies no JSON subcolumns
        bool allow_uuid_clause = false;      /// accept a trailing `UUID '...'`; requires `table_name`
        bool allow_query_parameter = false;
        bool allow_json_subcolumns = true;   /// `.:Type`, `.^path`, `.@path` and `[]` sugar for JSON subcolumns
        Highlight highlight = Highlight::identifier;
    };

    explicit ParserCompoundIdentifier(Options options_)
        : options(options_)
    {
        if (options.table_name)
            options.allow_json_subcolumns = false;
        options.allow_uuid_clause = options.allow_uuid_clause && options.table_name;
    }

    /// legacy spelling: `table_name_with_optional_uuid` means table name, `UUID` clause allowed, no JSON subcolumns
    explicit ParserCompoundIdentifier(
        bool table_name_with_optional_uuid_ = false, bool allow_query_parameter_ = false, Highlight highlight_type_ = Highlight::identifier)
        : ParserCompoundIdentifier(Options{
            .table_name = table_name_with_optional_uuid_,
            .allow_uuid_clause = table_name_with_optional_uuid_,
            .allow_query_parameter = allow_query_parameter_,
            .highlight = highlight_type_})
    {
    }

    /// Checks if the identirier is actually a pair of a special delimiter and the identifier in back quotes.
    /// For example: :`UInt64`, ^`path` or @`path` from special JSON subcolumns.
    static std::optional<std::pair<char, String>> splitSpecialDelimiterAndIdentifierIfAny(const String & name);

protected:
    enum class SpecialDelimiter : char
    {
        NONE = '\0',
        JSON_PATH_DYNAMIC_TYPE = ':',
        JSON_PATH_PREFIX = '^',
        JSON_PATH_COMBINED = '@',
    };

    [[nodiscard]] const char * getName() const override { return "compound identifier"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
    Options options;
};

/** *, t.*, db.table.*, COLUMNS('<regular expression>') APPLY(...) or EXCEPT(...) or REPLACE(...)
  */
class ParserColumnsTransformers : public IParserBase
{
public:
    enum class ColumnTransformer : UInt8
    {
        APPLY,
        EXCEPT,
        REPLACE,
    };
    using ColumnTransformers = MultiEnum<ColumnTransformer, UInt8>;
    static constexpr auto AllTransformers
        = ColumnTransformers{ColumnTransformer::APPLY, ColumnTransformer::EXCEPT, ColumnTransformer::REPLACE};

    explicit ParserColumnsTransformers(ColumnTransformers allowed_transformers_ = AllTransformers)
        : allowed_transformers(allowed_transformers_)
    {
    }

    [[nodiscard]] MapWithMemoryTracking<String, Documentation> getDocumentation() const override;

protected:
    [[nodiscard]] const char * getName() const override { return "COLUMNS transformers"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
    ColumnTransformers allowed_transformers;
};


/// Just *
class ParserAsterisk : public IParserBase
{
public:
    using ColumnTransformers = ParserColumnsTransformers::ColumnTransformers;
    explicit ParserAsterisk(ColumnTransformers allowed_transformers_ = ParserColumnsTransformers::AllTransformers)
        : allowed_transformers(allowed_transformers_)
    {
    }

protected:
    [[nodiscard]] const char * getName() const override { return "asterisk"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;

    ColumnTransformers allowed_transformers;
};

/** Something like t.* or db.table.*
  */
class ParserQualifiedAsterisk : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "qualified asterisk"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/** COLUMNS(columns_names) or COLUMNS('<regular expression>')
  */
class ParserColumnsMatcher : public IParserBase
{
public:
    using ColumnTransformers = ParserColumnsTransformers::ColumnTransformers;
    explicit ParserColumnsMatcher(ColumnTransformers allowed_transformers_ = ParserColumnsTransformers::AllTransformers)
        : allowed_transformers(allowed_transformers_)
    {
    }

protected:
    [[nodiscard]] const char * getName() const override { return "COLUMNS matcher"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;

    ColumnTransformers allowed_transformers;
};

/** Qualified columns matcher identifier.COLUMNS(columns_names) or identifier.COLUMNS('<regular expression>')
  */
class ParserQualifiedColumnsMatcher : public IParserBase
{
public:
    using ColumnTransformers = ParserColumnsTransformers::ColumnTransformers;
    explicit ParserQualifiedColumnsMatcher(ColumnTransformers allowed_transformers_ = ParserColumnsTransformers::AllTransformers)
        : allowed_transformers(allowed_transformers_)
    {
    }

protected:
    [[nodiscard]] const char * getName() const override { return "qualified COLUMNS matcher"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;

    ColumnTransformers allowed_transformers;
};

// Allows to make queries like SELECT SUM(<expr>) FILTER(WHERE <cond>) FROM ...
class ParserFilterClause : public IParserBase
{
    [[nodiscard]] const char * getName() const override { return "filter"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

// Window reference (the thing that goes after OVER) for window function.
// Can be either window name or window definition.
class ParserWindowReference : public IParserBase
{
    [[nodiscard]] const char * getName() const override { return "window reference"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

class ParserWindowDefinition : public IParserBase
{
    [[nodiscard]] const char * getName() const override { return "window definition"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

// The WINDOW clause of a SELECT query that defines a list of named windows.
// Returns an ASTExpressionList of ASTWindowListElement's.
class ParserWindowList : public IParserBase
{
    [[nodiscard]] const char * getName() const override { return "WINDOW clause"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

class ParserCodecDeclarationList : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "codec declaration list"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/** Parse compression codec
  * CODEC(ZSTD(2))
  */
class ParserCodec : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "codec"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/// STATISTICS(tdigest(200))
class ParserStatisticsType : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "statistics"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/** Parse collation
  * COLLATE utf8_unicode_ci NOT NULL
  */
class ParserCollation : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "collation"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;

private:
    static const char * valid_collations[];
};

/// Fast path of cast operator "::".
/// It tries to read literal as text.
/// If it fails, later operator will be transformed to function CAST.
/// Examples: "0.1::Decimal(38, 38)", "[1, 2]::Array(UInt8)"
class ParserCastOperator : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "CAST operator"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/** NULL literal.
  */
class ParserNull : public IParserBase
{
protected:
    /// The keyword itself: `Expected` tells the variants apart by address.
    [[nodiscard]] const char * getName() const override;
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/** Bool literal.
  */
class ParserBool : public IParserBase
{
public:
    /// One object for every translation unit: `Expected` tells the variants apart by address.
    static constexpr char name[] = "Bool";

protected:
    [[nodiscard]] const char * getName() const override { return name; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/** Numeric literal.
  */
class ParserNumber : public IParserBase
{
public:
    /// One object for every translation unit: `Expected` tells the variants apart by address.
    static constexpr char name[] = "number";

protected:
    [[nodiscard]] const char * getName() const override { return name; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
    [[nodiscard]] Highlight highlight() const override { return Highlight::number; }
};

/** Unsigned integer, used in right hand side of tuple access operator (x.1).
  */
class ParserUnsignedInteger : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "unsigned integer"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};


/** String in single quotes.
  * String in heredoc $here$txt$here$ equivalent to 'txt'.
  */
class ParserStringLiteral : public IParserBase
{
public:
    explicit ParserStringLiteral(Highlight color_ = Highlight::string)
        : color(color_)
    {
    }

protected:
    [[nodiscard]] const char * getName() const override { return "string literal"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
    [[nodiscard]] Highlight highlight() const override { return color; }
    Highlight color;
};


/** An array or tuple of literals.
  * Arrays can also be parsed as an application of [] operator and tuples as an application of 'tuple' function.
  * But parsing the whole array/tuple as a whole constant seriously speeds up the analysis of expressions in the case of very large collection.
  * We try to parse the array or tuple as a collection of literals first (fast path),
  *  and if it did not work out (when the collection consists of complex expressions) -
  *  parse as an application of [] operator or 'tuple' function (slow path).
  */
template <typename Collection>
class ParserCollectionOfLiterals : public IParserBase
{
public:
    ParserCollectionOfLiterals(TokenType opening_bracket_, TokenType closing_bracket_)
        : opening_bracket(opening_bracket_)
        , closing_bracket(closing_bracket_)
    {
    }

protected:
    [[nodiscard]] const char * getName() const override { return "collection of literals"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;

private:
    TokenType opening_bracket;
    TokenType closing_bracket;
};

/// A tuple of literals with same type.
class ParserTupleOfLiterals : public IParserBase
{
public:
    ParserCollectionOfLiterals<Tuple> tuple_parser{TokenType::OpeningRoundBracket, TokenType::ClosingRoundBracket};

protected:
    [[nodiscard]] const char * getName() const override { return "tuple"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override { return tuple_parser.parse(pos, node, expected); }
};

class ParserArrayOfLiterals : public IParserBase
{
public:
    ParserCollectionOfLiterals<Array> array_parser{TokenType::OpeningSquareBracket, TokenType::ClosingSquareBracket};

protected:
    [[nodiscard]] const char * getName() const override { return "array"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override { return array_parser.parse(pos, node, expected); }
};

/** Parses all collections of literals and their various combinations
  * Used in parsing parameters for SET query
  */
class ParserAllCollectionsOfLiterals : public IParserBase
{
public:
    explicit ParserAllCollectionsOfLiterals(bool allow_map_ = true)
        : allow_map(allow_map_)
    {
    }

protected:
    [[nodiscard]] const char * getName() const override { return "combination of maps, arrays, tuples"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;

private:
    bool allow_map;
};


/** The literal is one of: NULL, UInt64, Int64, Float64, String.
  */
class ParserLiteral : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "literal"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};


/** The alias is the identifier before which `AS` comes. For example: AS x_yz123.
  */
class ParserAlias : public IParserBase
{
public:
    explicit ParserAlias(bool allow_alias_without_as_keyword_)
        : allow_alias_without_as_keyword(allow_alias_without_as_keyword_)
    {
    }

private:
    static const char * restricted_keywords[];

    bool allow_alias_without_as_keyword;

    [[nodiscard]] const char * getName() const override { return "alias"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/// Sets an alias parsed by `ParserAlias` on `node`, replacing a previous alias of either kind.
void setParsedAlias(ASTWithAlias & node, const ASTPtr & alias);


/** Prepared statements.
  * Parse query with parameter expression {name:type}.
  */
class ParserIdentifierOrSubstitution : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "identifier or substitution"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};


/** Prepared statements.
  * Parse query with parameter expression {name:type}.
  */
class ParserSubstitution : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "substitution"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
    [[nodiscard]] Highlight highlight() const override { return Highlight::substitution; }
};


/** MySQL-style global variable: @@var
  */
class ParserMySQLGlobalVariable : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "MySQL-style global variable"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};


/** An expression element, possibly with an alias, if appropriate.
  */
class ParserWithOptionalAlias : public IParserBase
{
public:
    ParserWithOptionalAlias(ParserPtr && elem_parser_, bool allow_alias_without_as_keyword_)
        : elem_parser(std::move(elem_parser_))
        , allow_alias_without_as_keyword(allow_alias_without_as_keyword_)
    {
    }

protected:
    ParserPtr elem_parser;
    bool allow_alias_without_as_keyword;

    [[nodiscard]] const char * getName() const override { return "element of expression with optional alias"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/** Element of storage ORDER BY expression - same as expression element, but in addition, ASC[ENDING] | DESC[ENDING] could be specified
  */
class ParserStorageOrderByElement : public IParserBase
{
public:
    explicit ParserStorageOrderByElement(bool allow_order_, bool stop_at_and_insert_ = false)
        : allow_order(allow_order_)
        , stop_at_and_insert(stop_at_and_insert_)
    {
    }

protected:
    bool allow_order;
    bool stop_at_and_insert;

    [[nodiscard]] const char * getName() const override { return "element of storage ORDER BY expression"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/** Element of ORDER BY expression - same as expression element, but in addition, ASC[ENDING] | DESC[ENDING] could be specified
  *  and optionally, NULLS LAST|FIRST
  *  and optionally, COLLATE 'locale'.
  *  and optionally, WITH FILL [FROM x] [TO y] [STEP z]
  */
class ParserOrderByElement : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "element of ORDER BY expression"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/** Element of INTERPOLATE expression
  */
class ParserInterpolateElement : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "element of INTERPOLATE expression"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/** Parser for function with arguments like KEY VALUE (space separated)
  * no commas allowed, just space-separated pairs.
  */
class ParserFunctionWithKeyValueArguments : public IParserBase
{
public:
    explicit ParserFunctionWithKeyValueArguments(bool brackets_can_be_omitted_ = false)
        : brackets_can_be_omitted(brackets_can_be_omitted_)
    {
    }

protected:
    [[nodiscard]] const char * getName() const override { return "function with key-value arguments"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;

    /// brackets for function arguments can be omitted
    bool brackets_can_be_omitted;
};

/** Table engine, possibly with parameters. See examples from ParserIdentifierWithParameters
  * Parse result is ASTFunction, with or without arguments.
  */
class ParserIdentifierWithOptionalParameters : public IParserBase
{
protected:
    [[nodiscard]] const char * getName() const override { return "identifier with optional parameters"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
};

/** Element of TTL expression - same as expression element, but in addition,
  * TO DISK 'xxx' | TO VOLUME 'xxx' | DELETE could be specified
  */
class ParserTTLElement : public IParserBase
{
public:
    explicit ParserTTLElement(bool stop_at_and_insert_ = false) : stop_at_and_insert(stop_at_and_insert_) {}

protected:
    [[nodiscard]] const char * getName() const override { return "element of TTL expression"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
    bool stop_at_and_insert;
};

/// Part of the UPDATE command or TTL with GROUP BY of the form: col_name = expr
class ParserAssignment : public IParserBase
{
public:
    explicit ParserAssignment(bool stop_at_and_insert_ = false) : stop_at_and_insert(stop_at_and_insert_) {}

protected:
    [[nodiscard]] const char * getName() const override { return "column assignment"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override;
    bool stop_at_and_insert;
};

/** Parses a data type and returns its text - see `astText` - or nothing if there is no data type at
  * `pos`. The parsed AST is thrown away: every place that parses a type inside an expression needs
  * only the text, because that is how `CAST` and `defaultValueOfTypeName` carry a type.
  */
std::optional<String> parseDataTypeAsText(IParser::Pos & pos, Expected & expected);

/** A literal read as text by `parseLiteralAsText`, together with what the numbers in it look like.
  * The shape says which target types read the text back as the value it stands for: an integer type
  * does not read a fractional numeral, an unsigned one does not read a negative number, and none of
  * them reads a quoted string.
  */
struct LiteralAsText
{
    String text;
    /// Nothing in it is a string literal.
    bool all_numbers = true;
    /// Every number in it is written without a fractional part and without an exponent.
    bool all_integers = true;
    /// No number in it is negative.
    bool all_non_negative = true;
    /// It holds a `NULL`, which only a `Nullable` target reads back.
    bool has_null = false;
    /// It holds a round bracket, which the text keeps as a tuple even where the expression parser reads it as a
    /// parenthesized expression: `[(1)]` is the array `[1]` in an expression.
    bool has_round_bracket = false;
};

/** Reads a literal - a number, or an array or a tuple of numbers, strings and `NULL`s - as text, leaving
  * `pos` right after it. Casting the text with the target type is what makes `CAST` exact:
  * `0.1::Decimal256(76)` keeps all 76 digits, instead of reading `0.1` as a `Float64` and rounding
  * it on the way to the `Decimal`.
  *
  * Returns false, leaving `pos` where it was, if there is no such literal ahead, or if it holds a
  * number written in a form that no type reads back - see `isPlainDecimalNumeral`.
  */
bool parseLiteralAsText(IParser::Pos & pos, LiteralAsText & literal);

/** The text of a literal that was not written as one `parseLiteralAsText` reads - `(0.1)`, `0xFF`,
  * `+1` - taken from the literal as it is formatted, which is how it is written back into a query:
  * `255` for `0xFF`. Nothing if the formatted literal is not something `parseLiteralAsText` reads,
  * such as a string or a `Bool`. `outer_pos` only lends its recursion limits.
  */
std::optional<LiteralAsText> literalAsText(const ASTLiteral & literal, const IParser::Pos & outer_pos);

/** True if the type written as `type_text` reads `literal` back as the value it stands for, and more
  * precisely than a numeric literal carries it. Only `Decimal` and the integers wider than 64 bits
  * do: for every other type, reading the text is either no more precise or means something else
  * entirely - `CAST(1 AS DateTime)` is one second past the epoch, while `'1'` as a `DateTime` is a
  * calendar date. `outer_pos` is the position in the query the type came from, and only lends its
  * recursion limits to parsing `type_text`.
  */
bool typeReadsLiteralExactly(const String & type_text, const LiteralAsText & literal, const IParser::Pos & outer_pos);

/** The argument of a cast to the type written as `type_text`, put back as the text the type reads
  * when the argument is a literal and the type reads the text more precisely than the literal
  * carries the value - see `typeReadsLiteralExactly` - or `argument` itself otherwise. `spelled` is
  * the argument as read off the query by `parseLiteralAsText`, when it was written as a plain
  * literal; without it, the text is taken from the literal as it is formatted - see `literalAsText`.
  * The decision is the same for a query and for the query written back from its AST, which is what
  * keeps the AST the same after being formatted and parsed back.
  */
ASTPtr exactCastArgument(
    const ASTPtr & argument, const std::optional<LiteralAsText> & spelled, const String & type_text, const IParser::Pos & pos);

/// `CAST(expr, 'type')`, the canonical form of every way of writing a cast.
ASTPtr createFunctionCast(const ASTPtr & expr_ast, String type_text);

}
