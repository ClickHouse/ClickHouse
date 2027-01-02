#include <Core/Mongo/Document.h>

#include <Common/Exception.h>
#include <Common/StringWithMemoryTracking.h>
#include <Core/Mongo/MongoProtocol.h>
#include <base/unaligned.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

namespace MongoProtocol
{

Document::Document(BSON::Document document_) : document(std::move(document_))
{
}

void Document::deserialize(ReadBuffer & in)
{
    UInt32 doc_size = 0;
    readBinaryLittleEndian(doc_size, in);

    /// The size is the first field of an unvalidated BSON document taken from the wire.
    /// It must be checked before it is used for an allocation: a too small value would
    /// underflow the subtraction below, and a too large one would either allocate an
    /// arbitrary amount of memory or read past the end of the current message.
    if (doc_size < MIN_DOCUMENT_SIZE)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Invalid BSON document size {}, it must be at least {}", doc_size, MIN_DOCUMENT_SIZE);

    /// A message may be larger than one document - it carries a header and several sections - so
    /// the limit of a message does not bound a document. `maxBsonObjectSize` of the handshake
    /// promises the client that a document of more than `MAX_BSON_OBJECT_SIZE` bytes is refused,
    /// and the same limit bounds the documents this server produces, so it is enforced here
    /// rather than letting an oversized document through to a handler.
    if (doc_size > MAX_BSON_OBJECT_SIZE)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Invalid BSON document size {}: it is larger than the maximum of {} bytes",
            doc_size,
            MAX_BSON_OBJECT_SIZE);

    const size_t rest_of_document = doc_size - sizeof(doc_size);
    if (rest_of_document > in.available())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Invalid BSON document size {}: it does not fit into the remaining {} bytes of the message",
            doc_size,
            in.available() + sizeof(doc_size));

    StringWithMemoryTracking data;
    data.resize(doc_size);
    unalignedStoreLittleEndian<UInt32>(data.data(), doc_size);
    in.readStrict(data.data() + sizeof(doc_size), rest_of_document);

    /// Checks the length and the terminator. The elements are checked while they are read,
    /// so a malformed element is reported by the handler that reads it.
    document = BSON::Document(std::move(data));
}

void Document::serialize(WriteBuffer & out) const
{
    const auto data = document.data();
    out.write(data.data(), data.size());
}

std::vector<String> Document::getDocumentKeys() const
{
    std::vector<String> result;
    for (const auto & element : document)
        result.emplace_back(element.name());
    return result;
}

rapidjson::Document Document::getRapidJSONRepresentation() const
{
    String json = getJSON();
    rapidjson::Document json_doc;
    /// Without full precision RapidJSON may round a number to a neighbouring double, which would
    /// then be stored or compared instead of the one the client sent.
    if (json_doc.Parse<rapidjson::kParseFullPrecisionFlag>(json.c_str()).HasParseError())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect bson: can not convert the document to JSON");
    return json_doc;
}

String Document::getJSON() const
{
    return document.toJSON();
}

}

}
