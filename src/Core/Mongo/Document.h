#pragma once

#include <Core/Mongo/MongoProtocol.h>
#include <Core/MongoDB/BSON.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <rapidjson/document.h>
#include <rapidjson/rapidjson.h>


namespace DB::MongoProtocol
{

/// A single BSON document of a message, in its wire representation.
class Document : public FrontMessage, BackendMessage
{
public:
    Document() = default;

    /// The interfaces have no state to copy.
    Document(const Document & other) : document(other.document) { }
    Document(Document && other) noexcept : document(std::move(other.document)) { }

    /// Takes a document built with `BSON::DocumentBuilder` or read from another document.
    explicit Document(BSON::Document document_);

    void deserialize(ReadBuffer & in) override;

    void serialize(WriteBuffer & out) const override;

    [[nodiscard]] Int32 size() const override { return static_cast<Int32>(document.data().size()); }

    [[nodiscard]] std::vector<String> getDocumentKeys() const;

    [[nodiscard]] std::string_view getDoc() const { return document.data(); }

    /// Returns the document as an owning rapidjson value. The returned Document
    /// owns its allocator, so the JSON stays valid after this function returns
    /// (the data must not reference the temporary local document's allocator).
    [[nodiscard]] rapidjson::Document getRapidJSONRepresentation() const;

    [[nodiscard]] BSON::DocumentView view() const { return document.view(); }

    /// The MongoDB Extended JSON in its legacy form, see `BSON::DocumentView::toJSON`.
    [[nodiscard]] String getJSON() const;

private:
    BSON::Document document;
};

}
