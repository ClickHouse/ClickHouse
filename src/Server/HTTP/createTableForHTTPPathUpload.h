#pragma once

#include <Interpreters/Context_fwd.h>
#include <base/types.h>

#include <memory>


namespace DB
{

class PeekableReadBuffer;
class ReadBuffer;
struct StorageID;

/// The two functions below implement the `http_put_create_table_with_inferred_schema_if_not_exists` setting:
/// an HTTP `PUT` table upload (`PUT /database/table.format`) creates its destination table if it does not exist.

/// The request body is a stream that cannot be read twice, while the structure of the table is inferred from it
/// before the `INSERT` reads it. Returns a buffer that reads from `body` and can replay the data read ahead.
std::unique_ptr<PeekableReadBuffer> makePeekableHTTPPathUploadBody(std::unique_ptr<ReadBuffer> body);

/// Creates the table `table_id` if it does not exist.
///
/// The structure of the table is inferred from the uploaded data in the format `format_name`, the same way as the
/// `file`, `url` and `s3` table functions do it. The table is created the way a `CREATE TABLE` query without the
/// `ENGINE` and `ORDER BY` clauses creates it: with the engine from the `default_table_engine` setting and with
/// an empty primary key. The query runs as the requesting user, with every check of a `CREATE TABLE` query.
///
/// `body` is left at the position it had: the `INSERT` reads the data that the schema inference has read once more.
void createTableForHTTPPathUploadIfNotExists(
    const StorageID & table_id, const String & format_name, PeekableReadBuffer & body, const ContextPtr & context);

}
