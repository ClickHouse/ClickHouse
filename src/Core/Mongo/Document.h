#pragma once

#include <Core/Mongo/MongoProtocol.h>
#include <Core/MongoDB/BSON.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <rapidjson/document.h>
#include <rapidjson/rapidjson.h>


namespace DB::MongoProtocol
{

/// A single BSON document of a message, as it is read from or written to the wire.
class Document : public FrontMessage, BackendMessage
{
public:
    Document() = default;

    explicit Document(BSON::Document document_) : document(std::move(document_)) { }

    /// The bases hold no state, and their implicit copy is deprecated.
    Document(const Document & other) : document(other.document) { }
    Document(Document && other) noexcept : document(std::move(other.document)) { }
    Document & operator=(const Document & other)
    {
        document = other.document;
        return *this;
    }
    Document & operator=(Document && other) noexcept
    {
        document = std::move(other.document);
        return *this;
    }

    void deserialize(ReadBuffer & in) override;

    void serialize(WriteBuffer & out) const override;

    Int32 size() const override { return static_cast<Int32>(document.data().size()); }

    std::vector<String> getDocumentKeys() const;

    /// The encoded document, with its length and terminator.
    std::string_view data() const { return document.data(); }

    BSON::DocumentView view() const { return document.view(); }

    /// Returns the document as an owning rapidjson value. The returned Document
    /// owns its allocator, so the JSON stays valid after this function returns
    /// (the data must not reference the temporary local document's allocator).
    rapidjson::Document getRapidJSONRepresentation() const;

    /// The MongoDB Extended JSON of the document in its legacy form.
    String getJSON() const;

private:
    BSON::Document document;
};

}
