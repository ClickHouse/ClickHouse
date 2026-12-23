#pragma once

#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>


namespace DB
{

class MergeTreeData;

/// ALTER TABLE table FETCH PARTITION partition FROM remote('host[:port]', db.table[, 'user'[, 'password']])
/// ALTER TABLE table FETCH PARTITION partition FROM remoteSecure(...)
///
/// Downloads a partition of a table of another server, which can belong to another cluster, and adds its data to `storage`.
/// The data is added to what the table has, as `RESTORE` with `allow_non_empty_tables` does, so the query can be
/// repeated for other servers to collect the data of several shards in one table.
///
/// `remote_function` only tells where to connect to, with the syntax of the table functions `remote` and
/// `remoteSecure`: the table functions themselves are not used.
///
/// It works as a backup and a restore without a place to keep the backup: this server sends the query
/// `BACKUP TABLE db.table PARTITION partition TO Client` to the other one, which answers with the backup as a stream
/// (see `BackupStreamFormat.h`), and the stream is restored into `storage` while it arrives.
/// So the user of the other server needs the `BACKUP` privilege for its table.
void fetchPartitionFromRemote(MergeTreeData & storage, const ASTPtr & partition, const ASTPtr & remote_function, ContextPtr query_context);

}
