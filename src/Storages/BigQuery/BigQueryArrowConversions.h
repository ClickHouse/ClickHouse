#pragma once

#include "config.h"

#if USE_BIGQUERY_STORAGE_API

#include <Columns/IColumn.h>
#include <DataTypes/IDataType.h>
#include <Storages/BigQuery/BigQuerySchema.h>

#include <string_view>

namespace DB
{

/// The BigQuery Storage Read API returns the rows as Arrow record batches, which the native Arrow reader
/// decodes into the types the columns are declared with. The exceptions are handled here.

/// Throws if a column of the field cannot be read through the Storage Read API (INTERVAL and RANGE).
void checkBigQueryFieldIsReadableAsArrow(const BigQueryField & field);

/// Whether `checkBigQueryFieldIsReadableAsArrow` passes for the field.
bool bigQueryFieldIsReadableAsArrow(const BigQueryField & field);

/// Whether the Arrow reader cannot produce a column of the field declared as `declared_type` by itself: the
/// field is, or has inside, a GEOGRAPHY, which comes as WKT text and is parsed into the `Geometry` type, or a
/// DATETIME declared in another time zone than UTC, which comes as the civil time read as if it were in UTC.
bool bigQueryFieldNeedsArrowConversion(const BigQueryField & field, const DataTypePtr & declared_type);

/// The type the Arrow reader is asked for a column of the field that is declared as `declared_type`.
/// It is `declared_type` itself unless the field needs a conversion.
DataTypePtr bigQueryArrowReadType(const BigQueryField & field, const DataTypePtr & declared_type);

/// Converts a column of the type `bigQueryArrowReadType` to `declared_type`.
ColumnPtr convertBigQueryArrowColumn(const ColumnPtr & column, const BigQueryField & field, const DataTypePtr & declared_type);

/// Checks that the Arrow schema of a read session (an encapsulated Arrow IPC `Schema` message) is the one
/// the Storage Read API returns for `fields`. The fields are the snapshot of the schema of the table the
/// query was analyzed with, while the session reads the table as it is when the session is created, so a
/// difference means that the table has been changed in between. The Arrow reader would convert the values
/// of another type to the declared one where it can, and the query would return what the table does not
/// contain; the query is rejected instead.
void checkBigQueryArrowSchema(std::string_view serialized_schema, const BigQueryFields & fields, const String & table_name);

}

#endif
