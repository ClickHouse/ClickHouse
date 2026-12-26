#pragma once

#include <Interpreters/Context_fwd.h>
#include <Storages/StorageInMemoryMetadata.h>


namespace DB
{

class ASTCreateQuery;

/** The data parts of a table of another server can be adopted by a table of this server
  * (see `ALTER TABLE ... FETCH PARTITION ... FROM remote(...)`). The other table is not a table of this server,
  * and all that is known about it is its definition.
  *
  * Returns the part of the metadata of a `MergeTree` table that tells if its data parts fit another table
  * (see `MergeTreeData::checkStructureOfAdoptedParts`), built from the definition of the table: the columns,
  * the partition key, the sorting key, the primary key, the secondary indices and the projections.
  * The rest of the metadata is not filled.
  *
  * Throws an exception if it is not a definition of a table of the `MergeTree` family with a sorting key.
  */
StorageMetadataPtr getMetadataOfAdoptedParts(const ASTCreateQuery & create_query, ContextPtr context);

}
