#pragma once

#include <Common/XML/InputDecoder.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>


/** A streaming parser of XML: the replacement of the `expat` library.
  *
  * It reads a document from an `IInput` in portions and reports what it finds to an `IHandler`,
  * so the memory it needs does not depend on the size of the document, only on the size of its largest tag.
  * This is what the configuration files and the metadata of backups are read with (through the SAX and DOM classes of Poco).
  *
  * The parser checks that the document is well-formed, and implements the part of XML 1.0 that is in use:
  * - elements, attributes, character data, CDATA sections, comments, processing instructions, the XML declaration;
  * - the predefined entities (`&lt;`, `&gt;`, `&amp;`, `&quot;`, `&apos;`) and character references;
  * - normalization of line ends and of attribute values;
  * - namespaces (optionally);
  * - the UTF-8, UTF-16, ISO-8859-1 and US-ASCII encodings, and other single-byte encodings through a callback.
  *
  * What it does not implement, on purpose:
  * - Document type definitions. A document type declaration is accepted if it has no internal subset,
  *   and it is only reported: the external subset is never read. A declaration with an internal subset is an error.
  *   So there are no entities other than the predefined ones (a reference to another entity is an error),
  *   no default values of attributes, and the values of all attributes are normalized as `CDATA`.
  * - Validation.
  *
  * The library depends only on the headers of `base` and `src/Common`, so that the libraries of `base` can link with it.
  */
namespace DB::XML
{

/// The name of an element or of an attribute.
struct Name
{
    /// The name as it is written in the document: with the prefix, if it has one.
    std::string_view qualified_name;

    /// The fields below are filled only if namespaces are processed (see `ParserSettings::namespaces`).

    /// The name of the namespace. It is empty if the name is not in a namespace.
    std::string_view namespace_uri;
    /// The name without the prefix.
    std::string_view local_name;
};

struct Attribute
{
    Name name;
    /// The normalized value: the references are replaced with the characters they refer to,
    /// and every whitespace character is replaced with a space.
    std::string_view value;
};

/// The receiver of the contents of a document.
/// The strings that are passed to the methods are valid only during the call.
class IHandler
{
public:
    virtual ~IHandler() = default;

    virtual void startElement(const Name & name, std::span<const Attribute> attributes) = 0;
    virtual void endElement(const Name & name) = 0;

    /// A piece of character data. The parser can split a contiguous text into several pieces in any way:
    /// it does this at the references, at the line ends that it normalizes and at the boundaries of the portions of the input.
    /// A piece is never empty. The text of a CDATA section is reported in the same way, between `startCDATA` and `endCDATA`.
    virtual void characters(std::string_view text) = 0;

    /// The data is the text after the target without the whitespace between them.
    virtual void processingInstruction(std::string_view /*target*/, std::string_view /*data*/) {}
    virtual void comment(std::string_view /*text*/) {}

    virtual void startCDATA() {}
    virtual void endCDATA() {}

    /// The document type declaration. The identifiers are empty if the declaration does not have them.
    virtual void startDocumentType(std::string_view /*name*/, std::string_view /*public_id*/, std::string_view /*system_id*/) {}
    virtual void endDocumentType() {}

    /// The declaration of a namespace: only if namespaces are processed.
    /// The prefix is empty for the default namespace. The mappings of an element start before its `startElement`
    /// and end after its `endElement`.
    virtual void startPrefixMapping(std::string_view /*prefix*/, std::string_view /*uri*/) {}
    virtual void endPrefixMapping(std::string_view /*prefix*/) {}
};

struct ParserSettings
{
    /// Process namespaces as in "Namespaces in XML 1.0": the attributes `xmlns` and `xmlns:prefix` are declarations
    /// of namespaces instead of attributes, and the names of elements and attributes are resolved.
    /// The prefix of a name is what precedes its first colon, and the rest is the local name:
    /// the parser does not check that a name has at most one colon.
    /// Otherwise a colon is an ordinary character of a name.
    bool namespaces = false;

    /// Called for an encoding from the XML declaration that is not one of UTF-8, UTF-16, ISO-8859-1 and US-ASCII.
    /// It fills the table of a single-byte encoding and returns true, or returns false if it does not know the encoding.
    std::function<bool(std::string_view name, SingleByteEncoding & encoding)> unknown_encoding_handler;
};

struct Position
{
    /// Counted from one.
    size_t line = 1;
    /// Counted from zero, in characters.
    size_t column = 0;
};

enum class ErrorCode : uint8_t
{
    SyntaxError,
    NoElementFound,
    InvalidToken,
    UnclosedToken,
    PartialCharacter,
    TagMismatch,
    DuplicateAttribute,
    JunkAfterDocumentElement,
    UndefinedEntity,
    BadCharacterReference,
    MisplacedXMLDeclaration,
    UnknownEncoding,
    IncorrectEncoding,
    UnclosedCDATASection,
    BadXMLDeclaration,
    BadPublicIdentifier,
    UnboundPrefix,
    UndeclaringPrefix,
    ReservedPrefixXML,
    ReservedPrefixXMLNS,
    ReservedNamespaceURI,
    InternalSubsetNotSupported,
};

/// The description of the error, without the position.
std::string_view getErrorMessage(ErrorCode code);

/// The document is not well-formed, or it uses what the parser does not support.
class Exception : public std::exception
{
public:
    Exception(ErrorCode code_, Position position_) : code(code_), position(position_) {}

    [[nodiscard]] const char * what() const noexcept override { return getErrorMessage(code).data(); }

    ErrorCode code;
    Position position;
};

class Parser
{
public:
    Parser(IInput & input_, IHandler & handler_, const ParserSettings & settings_ = {});
    ~Parser();

    /// Parses the document to its end. Throws `Exception` if it is not well-formed.
    /// The exceptions of the handler and of the input pass through.
    void parse();

    /// Reports everything through the next start or end tag. An empty element reports both in one call.
    /// Returns false after checking the epilog and reaching the end of the document.
    bool parseNextTag();

    /// Where the markup or the text that is being reported to the handler starts.
    Position getPosition();

private:
    struct RawAttribute
    {
        /// Offsets in the buffer.
        size_t name_begin = 0;
        size_t name_end = 0;
        /// The value as it is written, without the quotes.
        size_t value_begin = 0;
        size_t value_end = 0;
        /// The value has references or whitespace characters other than a space.
        bool needs_normalization = false;
    };

    struct OpenElement
    {
        /// The offset of the qualified name in `open_element_names`.
        size_t name_offset = 0;
        /// The index in `declared_prefixes` of the first namespace that the element declares.
        size_t declared_prefixes_begin = 0;
    };

    IHandler & handler;
    ParserSettings settings;
    InputDecoder decoder;

    /// A window of the document in UTF-8. The parser addresses it by offsets, because reading the next portion can reallocate it.
    std::unique_ptr<char[]> buffer;
    size_t buffer_capacity = 0;
    /// The start of the markup or of the piece of text that is being parsed. The data before it is not needed anymore.
    size_t token = 0;
    /// The next byte to parse.
    size_t pos = 0;
    /// The end of the data.
    size_t end = 0;
    bool input_finished = false;
    bool started = false;

    /// The line and the column of `position_offset`.
    size_t position_offset = 0;
    Position position;
    bool position_after_carriage_return = false;

    std::vector<RawAttribute> raw_attributes;
    std::vector<Attribute> attributes;
    /// Indices of attributes, to sort them in the search for duplicates.
    std::vector<size_t> attribute_order;
    /// The values of the attributes that had to be normalized.
    std::string attribute_values;
    /// A copy of a comment, of the data of a processing instruction or of a public identifier that had to be normalized.
    std::string scratch;

    std::string open_element_names;
    std::vector<OpenElement> open_elements;

    /// For every prefix, the names of the namespaces it is bound to in the open elements, the innermost one is the last.
    /// The empty prefix is the default namespace.
    std::map<std::string, std::vector<std::string>, std::less<>> namespace_bindings;
    /// The prefixes that the open elements declare, in the order of declaration.
    std::vector<std::string> declared_prefixes;

    [[noreturn]] void fail(ErrorCode code, size_t offset);
    [[noreturn]] void failAtEndOfInput(ErrorCode code);
    void advancePosition(size_t offset);

    void beginToken();
    bool fill();
    bool ensure(size_t count);
    int peek();

    int skipPlain(const std::array<uint8_t, 256> & table);
    bool skipWhitespace();
    bool skipName();
    void skipReference();
    [[nodiscard]] std::string_view view(size_t begin, size_t end_) const { return {buffer.get() + begin, end_ - begin}; }

    void parseXMLDeclaration();
    void applyDeclaredEncoding(size_t name_begin, size_t name_end);
    void parseProlog();
    std::string_view skipDeclarationKeyword();
    void parseDocumentType(bool is_allowed);
    void parseEpilog();
    void skipWhitespaceBetweenMarkup();
    [[noreturn]] void failOnUnexpectedCharacter(ErrorCode code);

    void parseStartTag();
    void parseEndTag();
    void parseComment();
    void parseProcessingInstruction(ErrorCode xml_declaration_error);
    void parseCDATASection();
    void parseReference();
    void parseText();
    bool skipSpecialCharacterOfText();
    void skipNonASCIICharacterOfText(uint8_t byte_class);
    bool ensureInText(size_t count);
    void flushText();

    void processAttributes();
    size_t findDuplicateAttribute();
    std::string_view normalizeAttributeValue(const RawAttribute & attribute);
    size_t appendReference(size_t offset, std::string & out, bool in_attribute);
    std::string_view normalizeLineEnds(size_t begin, size_t end_);

    void declareNamespace(std::string_view prefix, std::string_view uri);
    void resolveName(Name & name, bool is_attribute);
    void endElement(std::string_view qualified_name, size_t declared_prefixes_begin);
};

}
