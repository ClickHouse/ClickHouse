#pragma once

#include "config.h"

#if USE_LIBPQXX

#include <Core/Field.h>
#include <DataTypes/DataTypePtr_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <pqxx/pqxx>

/// libpq's PGconn.
struct pg_conn;


namespace DB
{

class WriteBuffer;

pg_conn * getLibpqConnection(const pqxx::dbtransaction & tx);

/// `String`, `FixedString`, and arrays of them: the types that a `bytea` or `bytea[]` column is read into as bytes.
bool canHoldBytea(const DataTypePtr & type);

/// For every column of the result of `query`: whether its type is `bytea` or `bytea[]` (or a domain over them).
/// The query is only prepared and described, not executed, so this needs no privileges on the table.
/// Empty if the server does not describe queries (ClickHouse itself, which has no `bytea`).
VectorWithMemoryTracking<bool> describeByteaColumns(pqxx::dbtransaction & tx, const String & query);

/// Converts the text form of a `bytea` value, in any of the two formats of `bytea_output`, into the bytes.
void decodeBytea(std::string_view text, String & result);

/// Writes the hex text form of a `bytea` value.
void writeBytea(std::string_view bytes, WriteBuffer & out);

/// Writes an array of strings, of any number of dimensions, as a text form of `bytea[]`.
void writeByteaArray(const Array & array, WriteBuffer & out);

}

#endif
