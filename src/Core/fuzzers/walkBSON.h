#pragma once

#include <Core/MongoDB/BSON.h>
#include <Common/Exception.h>

/// What the MongoDB fuzzers do with a decoded document: every element is read with the getter of its type,
/// the nested documents are walked recursively, and the document is copied and printed as JSON.

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace DB::BSON
{

inline void walkBSON(const DocumentView & document, size_t depth)
{
    /// MongoDB does not nest documents deeper than 100 levels, `MongoDBSource` refuses more than 200.
    if (depth > 200)
        return;

    for (const auto & element : document)
    {
        switch (element.type())
        {
            case BSONType::DOUBLE:
                (void)element.getDouble();
                break;
            case BSONType::STRING:
                (void)element.getString();
                break;
            case BSONType::DOCUMENT:
                walkBSON(element.getDocument(), depth + 1);
                break;
            case BSONType::ARRAY:
                walkBSON(element.getArray(), depth + 1);
                break;
            case BSONType::BINARY:
                (void)element.getBinary();
                break;
            case BSONType::OBJECT_ID:
                (void)element.getObjectId().toString();
                (void)element.getObjectId().getTimestamp();
                break;
            case BSONType::BOOL:
                (void)element.getBool();
                break;
            case BSONType::DATETIME:
                (void)element.getDateTime();
                break;
            case BSONType::REGEXP:
                (void)element.getRegex();
                break;
            case BSONType::DB_POINTER:
                (void)element.getDBPointer().id.toString();
                break;
            case BSONType::JAVA_SCRIPT_CODE:
                (void)element.getJavaScriptCode();
                break;
            case BSONType::SYMBOL:
                (void)element.getSymbol();
                break;
            case BSONType::JAVA_SCRIPT_CODE_W_SCOPE:
                walkBSON(element.getJavaScriptCodeWithScope().second, depth + 1);
                break;
            case BSONType::INT32:
                (void)element.getInt32();
                break;
            case BSONType::TIMESTAMP:
                (void)element.getTimestamp();
                break;
            case BSONType::INT64:
                (void)element.getInt64();
                break;
            case BSONType::DECIMAL128:
            {
                const String text = element.getDecimal128().toString();
                try
                {
                    (void)Decimal128::parse(text);
                }
                catch (const Exception & e)
                {
                    if (e.code() == ErrorCodes::LOGICAL_ERROR)
                        throw;
                }
                break;
            }
            case BSONType::UNDEFINED:
            case BSONType::NULL_VALUE:
            case BSONType::MIN_KEY:
            case BSONType::MAX_KEY:
                break;
        }

        (void)element.isTrue();
        if (element.isNumber())
        {
            try
            {
                (void)element.getNumberAsInt64();
            }
            catch (const Exception & e)
            {
                /// A `Double` with a fraction is not an integer.
                if (e.code() == ErrorCodes::LOGICAL_ERROR)
                    throw;
            }
        }
    }
}

/// Walks the document, prints it, and checks that a copy of all its elements is the same document.
inline void checkBSON(const DocumentView & document)
{
    walkBSON(document, 0);
    (void)document.toJSON();
    (void)document.find("ok");

    /// The document was iterated to its end, so every byte of it belongs to an element.
    const Document copy = DocumentBuilder().addElements(document).build();
    if (copy.data() != document.data())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A copy of the elements of a BSON document differs from the document");
}

}
