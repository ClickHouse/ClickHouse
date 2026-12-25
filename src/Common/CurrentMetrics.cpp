#include <Common/CurrentMetrics.h>
#include <Common/PackedStrings.h>


// clang-format off
/// Available metrics. Add something here as you wish.
/// If the metric is generic (i.e. not server specific)
/// it should be also added to src/Coordination/KeeperConstant.cpp
#define APPLY_FOR_BUILTIN_METRICS(M) \
    M(Query, "Number of executing queries") \
    M(ASTFuzzerAccumulatedFragments, "Number of AST fragments accumulated by the server-side AST fuzzer for use in future mutations.") \
    M(QueryNonInternal, "Number of executing non-internal queries (queries initiated by users, excluding internal queries from ClickHouse)") \
    M(WaitingQuery, "Number of queries waiting for asynchronous loading or startup to finish, limited by the 'max_waiting_queries' server setting") \
    M(Merge, "Number of background merges and mutations listed in `system.merges`: the ones being executed and the ones that wait for a free slot of the background pool") \
    M(MergeParts, "Number of source parts participating in current background merges") \
    M(Move, "Number of currently executing moves") \
    M(PartMutation, "Number of mutations (ALTER DELETE/UPDATE)") \
    M(ReplicatedFetch, "Number of data parts being fetched from replica") \
    M(ReplicatedSend, "Number of data parts being sent to replicas") \
    M(ReplicatedChecks, "Number of data parts checking for consistency") \
    M(BackgroundMergesAndMutationsPoolTask, "Number of active merges and mutations in an associated background pool") \
    M(BackgroundMergesAndMutationsPoolSize, "Limit on number of active merges and mutations in an associated background pool") \
    M(BackgroundFetchesPoolTask, "Number of active fetches in an associated background pool") \
    M(BackgroundFetchesPoolSize, "Limit on number of simultaneous fetches in an associated background pool") \
    M(BackgroundCommonPoolTask, "Number of active tasks in an associated background pool") \
    M(BackgroundCommonPoolSize, "Limit on number of tasks in an associated background pool") \
    M(BackgroundMovePoolTask, "Number of active tasks in BackgroundProcessingPool for moves") \
    M(BackgroundMovePoolSize, "Limit on number of tasks in BackgroundProcessingPool for moves") \
    M(AzureRequests, "Number of currently executing Azure requests") \
    M(BackgroundSchedulePoolTask, "Number of active tasks in BackgroundSchedulePool. This pool is used for periodic ReplicatedMergeTree tasks, like cleaning old data parts, altering data parts, replica re-initialization, etc.") \
    M(BackgroundSchedulePoolSize, "Limit on number of tasks in BackgroundSchedulePool. This pool is used for periodic ReplicatedMergeTree tasks, like cleaning old data parts, altering data parts, replica re-initialization, etc.") \
    M(BackgroundBufferFlushSchedulePoolTask, "Number of active tasks in BackgroundBufferFlushSchedulePool. This pool is used for periodic Buffer flushes") \
    M(BackgroundBufferFlushSchedulePoolSize, "Limit on number of tasks in BackgroundBufferFlushSchedulePool") \
    M(BackgroundDistributedSchedulePoolTask, "Number of active tasks in BackgroundDistributedSchedulePool. This pool is used for distributed sends that is done in background.") \
    M(BackgroundDistributedSchedulePoolSize, "Limit on number of tasks in BackgroundDistributedSchedulePool") \
    M(BackgroundMessageBrokerSchedulePoolTask, "Number of active tasks in BackgroundMessageBrokerSchedulePool for message streaming") \
    M(BackgroundMessageBrokerSchedulePoolSize, "Limit on number of tasks in BackgroundMessageBrokerSchedulePool for message streaming") \
    M(BackgroundStreamingSchedulePoolTask, "Number of active tasks in BackgroundStreamingSchedulePool for streaming queries tasks") \
    M(BackgroundStreamingSchedulePoolSize, "Limit on number of tasks in BackgroundStreamingSchedulePool for streaming queries tasks") \
    M(CacheDictionaryUpdateQueueBatches, "Number of 'batches' (a set of keys) in update queue in CacheDictionaries.") \
    M(CacheDictionaryUpdateQueueKeys, "Exact number of keys in update queue in CacheDictionaries.") \
    M(DiskSpaceReservedForMerge, "Disk space reserved for currently running background merges. It is slightly more than the total size of currently merging parts.") \
    M(DistributedSend, "Number of connections to remote servers sending data that was INSERTed into Distributed tables. Both synchronous and asynchronous mode.") \
    M(QueryPreempted, "Number of running tasks which are paused and waiting due to 'priority' setting.") \
    M(TCPConnection, "Number of connections to TCP server (clients with native interface), also included server-server distributed query connections") \
    M(MySQLConnection, "Number of client connections using MySQL protocol") \
    M(HTTPConnection, "Number of connections to HTTP server") \
    M(InterserverConnection, "Number of connections from other replicas to fetch parts") \
    M(PostgreSQLConnection, "Number of client connections using PostgreSQL protocol") \
    M(OpenFileForRead, "Number of files open for reading") \
    M(OpenFileForWrite, "Number of files open for writing") \
    M(Compressing, "Number of compress operations using internal compression codecs") \
    M(Decompressing, "Number of decompress operations using internal compression codecs") \
    M(ParallelCompressedWriteBufferThreads, "Number of threads in all instances of ParallelCompressedWriteBuffer - these threads are doing parallel compression and writing") \
    M(ParallelCompressedWriteBufferWait, "Number of threads in all instances of ParallelCompressedWriteBuffer that are currently waiting for buffer to become available for writing") \
    M(TotalTemporaryFiles, "Number of temporary files created") \
    M(TemporaryFilesForSort, "Number of temporary files created for external sorting") \
    M(TemporaryFilesForAggregation, "Number of temporary files created for external aggregation") \
    M(TemporaryFilesForJoin, "Number of temporary files created for JOIN") \
    M(TemporaryFilesForSet, "Number of temporary files created for `IN` sets in external memory") \
    M(TemporaryFilesForDistinct, "Number of temporary files created for external DISTINCT") \
    M(TemporaryFilesForLimitBy, "Number of temporary files created for external LIMIT BY") \
    M(DistributedQueryTemporaryFilesPendingRemoval, "Number of temporary files of distributed queries that wait for removal in background threads") \
    M(DistributedQueryTemporaryFilesRemoverThreads, "Number of threads that remove temporary files of distributed queries.") \
    M(DistributedQueryTemporaryFilesRemoverThreadsActive, "Number of threads that remove temporary files of distributed queries and run a task.") \
    M(DistributedQueryTemporaryFilesRemoverThreadsScheduled, "Number of queued or active jobs that remove temporary files of distributed queries.") \
    M(TemporaryFilesForMerge, "Number of temporary files for vertical merge") \
    M(TemporaryFilesForSerializationSpills, "Number of temporary files of serialized data spilled by part writes") \
    M(TemporaryFilesForPackedParts, "Number of temporary files with the buffered data of packed data parts being written") \
    M(TemporaryFilesForBackupPacks, "Number of temporary files with the pack objects of a packed backup downloaded by RESTORE") \
    M(PackedPartsBufferedBytes, "Amount of memory (bytes) allocated for the buffered data of packed data parts being written. The data moved to temporary files is not included.") \
    M(TemporaryFilesUnknown, "Number of temporary files created without known purpose") \
    M(Read, "Number of read (read, pread, io_getevents, etc.) syscalls in fly") \
    M(RemoteRead, "Number of read with remote reader in fly") \
    M(ReaderExecutorActive, "Number of live ReaderExecutor instances.") \
    M(ReaderExecutorChainedBufferBytes, "Bytes currently held in live ReaderExecutor chain buffers (OwnedChainedBuffer) -- live in-flight read memory, not a cumulative total.") \
    M(ReaderExecutorLongConnections, "Number of long source connections currently held open by ReaderExecutor for sequential read optimization.") \
    M(Write, "Number of write (write, pwrite, io_getevents, etc.) syscalls in fly") \
    M(NetworkReceive, "Number of threads receiving data from network. Only ClickHouse-related network interaction is included, not by 3rd party libraries.") \
    M(NetworkSend, "Number of threads sending data to network. Only ClickHouse-related network interaction is included, not by 3rd party libraries.") \
    M(SendScalars, "Number of connections that are sending data for scalars to remote servers.") \
    M(SendExternalTables, "Number of connections that are sending data for external tables to remote servers. External tables are used to implement GLOBAL IN and GLOBAL JOIN operators with distributed subqueries.") \
    M(QueryThread, "Number of query processing threads") \
    M(ReadonlyReplica, "Number of Replicated tables that are currently in readonly state due to re-initialization after ZooKeeper session loss or due to startup without ZooKeeper configured.") \
    M(ReplicaReady, "Indicates if the replica is ready for queries: 0 = no, 1 = yes") \
    M(MergeTreeLeaderElectionLeader, "Number of MergeTree tables with `leader_election` enabled for which this instance currently holds the leader lease and accepts writes.") \
    M(MergeTreeLeaderElectionFollower, "Number of MergeTree tables with `leader_election` enabled for which this instance is currently a follower (the table is in read-only mode).") \
    M(MemoryTracking, "Total amount of memory (bytes) tracked by the server. By default the background memory worker corrects this value on every tick from an external measurement of the memory the process really uses (see the `memory_worker_correct_memory_tracker` server setting), so it follows the measured usage rather than a plain count of allocations. See `MemoryTrackingUncorrected` for the value with no corrections applied.") \
    M(MemoryTrackingUncorrected, "The value the global memory tracker would have had with no corrections from a measurement applied: a plain counter to which allocations are added and from which deallocations are subtracted. It is a snapshot taken by the background memory worker on every tick (see `memory_worker_period_ms`), so it lags the counter by at most one tick, and it stays `0` when the worker is not running. The difference between the two is the current gap between the plain counter and the measured usage: besides the accounting drift, it includes the memory that the process uses but that never went through the counter, such as the pages retained by the allocator.") \
    M(MergesMutationsMemoryTracking, "Total amount of memory (bytes) allocated by background tasks (merges and mutations).") \
    M(MemoryTrackingUnmeasured, "Amount of memory (bytes) charged to the memory trackers that the measurement the background memory worker corrects `MemoryTracking` with cannot see: the pages of shared-memory files the server maps, such as the regions of executable user-defined functions (both while a query uses them and while a pooled process holds them idle). The memory worker adds it to the measurement on every correction, so that these charges keep counting towards `max_server_memory_usage`.") \
    M(ExecutableUDFSharedMemoryPooledBytes, "Total size in bytes of the shared-memory regions of executable user-defined functions that are currently charged to the server rather than to a query, because the pooled process holding them is idle between invocations. Measured from the backing files when each worker went back into the pool; a command that enlarges its own region file after that holds pages this does not count until its worker is borrowed again and discarded for it.") \
    M(EphemeralNode, "Number of ephemeral nodes hold in ZooKeeper.") \
    M(MaxAllocatedEphemeralLockSequentialNumber, "The maximum sequential number allocated for ephemeral lock znodes in ZooKeeper. Primarily influenced by the block numbers.") \
    M(ZooKeeperSession, "Number of sessions (connections) to ZooKeeper. Should be no more than one, because using more than one connection to ZooKeeper may lead to bugs due to lack of linearizability (stale reads) that ZooKeeper consistency model allows.") \
    M(ZooKeeperSessionExpired, "Number of expired global ZooKeeper sessions.") \
    M(ZooKeeperConnectionLossStartedTimestampSeconds, "Unix timestamp in seconds when ZooKeeper connection was lost, or 0 if connected successfully.") \
    M(ZooKeeperWatch, "Number of watches (event subscriptions) in ZooKeeper.") \
    M(ZooKeeperRequest, "Number of requests to ZooKeeper in fly.") \
    M(DelayedInserts, "Number of INSERT queries that are throttled due to high number of active data parts for partition in a MergeTree table.") \
    M(TransactionsRunning, "Number of running transactions started on this replica") \
    M(TransactionLatestSnapshot, "Latest CSN loaded from the transaction log; the `start_csn` of a new transaction's TID") \
    M(TransactionWatermark, "Global watermark; the snapshot a new transaction reads") \
    M(TransactionWatermarkLag, "Latest transaction snapshot minus the global watermark; new transactions read this many CSNs behind") \
    M(TransactionLogEntries, "Number of commit entries of the transaction log (`/log`) loaded by this replica") \
    M(ContextLockWait, "Number of threads waiting for lock in Context. This is global lock.") \
    M(StorageBufferRows, "Number of rows in buffers of Buffer tables") \
    M(StorageBufferBytes, "Number of bytes in buffers of Buffer tables") \
    M(DictCacheRequests, "Number of requests in fly to data sources of dictionaries of cache type.") \
    M(Revision, "Revision of the server. It is a number incremented for every release or release candidate except patch releases.") \
    M(VersionInteger, "Version of the server in a single integer number in base-1000. For example, version 11.22.33 is translated to 11022033.") \
    M(RWLockWaitingReaders, "Number of threads waiting for read on a table RWLock.") \
    M(RWLockWaitingWriters, "Number of threads waiting for write on a table RWLock.") \
    M(RWLockActiveReaders, "Number of threads holding read lock in a table RWLock.") \
    M(RWLockActiveWriters, "Number of threads holding write lock in a table RWLock.") \
    M(GlobalThread, "Number of threads in global thread pool.") \
    M(GlobalThreadActive, "Number of threads in global thread pool running a task.") \
    M(GlobalThreadScheduled, "Number of queued or active jobs in global thread pool.") \
    M(LocalThread, "Obsolete. Number of threads in local thread pools. The threads in local thread pools are taken from the global thread pool.") \
    M(LocalThreadActive, "Obsolete. Number of threads in local thread pools running a task.") \
    M(LocalThreadScheduled, "Obsolete. Number of queued or active jobs in local thread pools.") \
    M(MergeTreeDataSelectExecutorThreads, "Number of threads in the MergeTreeDataSelectExecutor thread pool.") \
    M(MergeTreeDataSelectExecutorThreadsActive, "Number of threads in the MergeTreeDataSelectExecutor thread pool running a task.") \
    M(MergeTreeDataSelectExecutorThreadsScheduled, "Number of queued or active jobs in the MergeTreeDataSelectExecutor thread pool.") \
    M(MergeTreeStatisticsLoaderThreads, "Number of threads in the thread pool for loading the statistics of data parts.") \
    M(MergeTreeStatisticsLoaderThreadsActive, "Number of threads in the thread pool for loading the statistics of data parts running a task.") \
    M(MergeTreeStatisticsLoaderThreadsScheduled, "Number of queued or active jobs in the thread pool for loading the statistics of data parts.") \
    M(BackgroundQueryThreads, "Number of threads in the background query thread pool.") \
    M(BackgroundQueryThreadsActive, "Number of threads in the background query thread pool running a task.") \
    M(BackgroundQueryThreadsScheduled, "Number of queued or active jobs in the background query thread pool.") \
    M(BackupsThreads, "Number of threads in the thread pool for BACKUP.") \
    M(BackupsThreadsActive, "Number of threads in thread pool for BACKUP running a task.") \
    M(BackupsThreadsScheduled, "Number of queued or active jobs for BACKUP.") \
    M(RestoreThreads, "Number of threads in the thread pool for RESTORE.") \
    M(RestoreThreadsActive, "Number of threads in the thread pool for RESTORE running a task.") \
    M(RestoreThreadsScheduled, "Number of queued or active jobs for RESTORE.") \
    M(MarksLoaderThreads, "Number of threads in thread pool for loading marks.") \
    M(MarksLoaderThreadsActive, "Number of threads in the thread pool for loading marks running a task.") \
    M(MarksLoaderThreadsScheduled, "Number of queued or active jobs in the thread pool for loading marks.") \
    M(IOPrefetchThreads, "Number of threads in the IO prefetch thread pool.") \
    M(IOPrefetchThreadsActive, "Number of threads in the IO prefetch thread pool running a task.") \
    M(IOPrefetchThreadsScheduled, "Number of queued or active jobs in the IO prefetch thread pool.") \
    M(IOWriterThreads, "Number of threads in the IO writer thread pool.") \
    M(IOWriterThreadsActive, "Number of threads in the IO writer thread pool running a task.") \
    M(IOWriterThreadsScheduled, "Number of queued or active jobs in the IO writer thread pool.") \
    M(IOThreads, "Number of threads in the IO thread pool.") \
    M(IOThreadsActive, "Number of threads in the IO thread pool running a task.") \
    M(IOThreadsScheduled, "Number of queued or active jobs in the IO thread pool.") \
    M(CompressionThread, "Number of threads in compression thread pools.") \
    M(CompressionThreadActive, "Number of threads in compression thread pools running a task.") \
    M(CompressionThreadScheduled, "Number of queued or active jobs in compression thread pools.") \
    M(ThreadPoolRemoteFSReaderThreads, "Number of threads in the thread pool for remote_filesystem_read_method=threadpool.") \
    M(ThreadPoolRemoteFSReaderThreadsActive, "Number of threads in the thread pool for remote_filesystem_read_method=threadpool running a task.") \
    M(ThreadPoolRemoteFSReaderThreadsScheduled, "Number of queued or active jobs in the thread pool for remote_filesystem_read_method=threadpool.") \
    M(ThreadPoolFSReaderThreads, "Number of threads in the thread pool for local_filesystem_read_method=threadpool.") \
    M(ThreadPoolFSReaderThreadsActive, "Number of threads in the thread pool for local_filesystem_read_method=threadpool running a task.") \
    M(ThreadPoolFSReaderThreadsScheduled, "Number of queued or active jobs in the thread pool for local_filesystem_read_method=threadpool.") \
    M(ObjectStorageQueueShutdownThreads, "Number of threads in object storage queue shutdown pool.") \
    M(ObjectStorageQueueShutdownThreadsActive, "Number of threads in object storage queue shutdown pool running a task.") \
    M(ObjectStorageQueueShutdownThreadsScheduled, "Number of queued or active jobs in object storage queue shutdown pool.") \
    M(ObjectStorageQueueMetadataCacheSizeBytes, "Size in bytes of ObjectStorageQueue metadata cache.") \
    M(ObjectStorageQueueMetadataCacheSizeElements, "Size in elements of ObjectStorageQueue metadata cache.") \
    M(DeltaLakeSnapshotCacheSizeElements, "Size in elements of DeltaLake snapshot cache.") \
    M(BackupsIOThreads, "Number of threads in the BackupsIO thread pool.") \
    M(BackupsIOThreadsActive, "Number of threads in the BackupsIO thread pool running a task.") \
    M(BackupsIOThreadsScheduled, "Number of queued or active jobs in the BackupsIO thread pool.") \
    M(DiskObjectStorageAsyncThreads, "Obsolete metric, shows nothing.") \
    M(DiskObjectStorageAsyncThreadsActive, "Obsolete metric, shows nothing.") \
    M(StorageHiveThreads, "Number of threads in the StorageHive thread pool.") \
    M(StorageHiveThreadsActive, "Number of threads in the StorageHive thread pool running a task.") \
    M(StorageHiveThreadsScheduled, "Number of queued or active jobs in the StorageHive thread pool.") \
    M(TablesLoaderBackgroundThreads, "Number of threads in the tables loader background thread pool.") \
    M(TablesLoaderBackgroundThreadsActive, "Number of threads in the tables loader background thread pool running a task.") \
    M(TablesLoaderBackgroundThreadsScheduled, "Number of queued or active jobs in the tables loader background thread pool.") \
    M(TablesLoaderForegroundThreads, "Number of threads in the tables loader foreground thread pool.") \
    M(TablesLoaderForegroundThreadsActive, "Number of threads in the tables loader foreground thread pool running a task.") \
    M(TablesLoaderForegroundThreadsScheduled, "Number of queued or active jobs in the tables loader foreground thread pool.") \
    M(DatabaseOnDiskThreads, "Number of threads in the DatabaseOnDisk thread pool.") \
    M(DatabaseOnDiskThreadsActive, "Number of threads in the DatabaseOnDisk thread pool running a task.") \
    M(DatabaseOnDiskThreadsScheduled, "Number of queued or active jobs in the DatabaseOnDisk thread pool.") \
    M(DatabaseBackupThreads, "Number of threads in the DatabaseBackup thread pool.") \
    M(DatabaseBackupThreadsActive, "Number of threads in the DatabaseBackup thread pool running a task.") \
    M(DatabaseBackupThreadsScheduled, "Number of queued or active jobs in the DatabaseBackup thread pool.") \
    M(DatabaseCatalogThreads, "Number of threads in the DatabaseCatalog thread pool.") \
    M(DatabaseCatalogThreadsActive, "Number of threads in the DatabaseCatalog thread pool running a task.") \
    M(DatabaseCatalogThreadsScheduled, "Number of queued or active jobs in the DatabaseCatalog thread pool.") \
    M(DestroyAggregatesThreads, "Number of threads in the thread pool for destroy aggregate states.") \
    M(DestroyAggregatesThreadsActive, "Number of threads in the thread pool for destroy aggregate states running a task.") \
    M(DestroyAggregatesThreadsScheduled, "Number of queued or active jobs in the thread pool for destroy aggregate states.") \
    M(HashJoinDestroyThreads, "Number of threads in the thread pool for destroying the right table of a hash join.") \
    M(HashJoinDestroyThreadsActive, "Number of threads in the thread pool for destroying the right table of a hash join running a task.") \
    M(HashJoinDestroyThreadsScheduled, "Number of queued or active jobs in the thread pool for destroying the right table of a hash join.") \
    M(HashedDictionaryThreads, "Number of threads in the HashedDictionary thread pool.") \
    M(HashedDictionaryThreadsActive, "Number of threads in the HashedDictionary thread pool running a task.") \
    M(HashedDictionaryThreadsScheduled, "Number of queued or active jobs in the HashedDictionary thread pool.") \
    M(CacheDictionaryThreads, "Number of threads in the CacheDictionary thread pool.") \
    M(CacheDictionaryThreadsActive, "Number of threads in the CacheDictionary thread pool running a task.") \
    M(CacheDictionaryThreadsScheduled, "Number of queued or active jobs in the CacheDictionary thread pool.") \
    M(ParallelFormattingOutputFormatThreads, "Number of threads in the ParallelFormattingOutputFormatThreads thread pool.") \
    M(ParallelFormattingOutputFormatThreadsActive, "Number of threads in the ParallelFormattingOutputFormatThreads thread pool running a task.") \
    M(ParallelFormattingOutputFormatThreadsScheduled, "Number of queued or active jobs in the ParallelFormattingOutputFormatThreads thread pool.") \
    M(MergeTreeBackgroundExecutorThreads, "Number of threads in the MergeTreeBackgroundExecutor thread pool.") \
    M(MergeTreeBackgroundExecutorThreadsActive, "Number of threads in the MergeTreeBackgroundExecutor thread pool running a task.") \
    M(MergeTreeBackgroundExecutorThreadsScheduled, "Number of queued or active jobs in the MergeTreeBackgroundExecutor thread pool.") \
    M(AsynchronousInsertThreads, "Number of threads in the AsynchronousInsert thread pool.") \
    M(AsynchronousInsertThreadsActive, "Number of threads in the AsynchronousInsert thread pool running a task.") \
    M(AsynchronousInsertThreadsScheduled, "Number of queued or active jobs in the AsynchronousInsert thread pool.") \
    M(QueryRunnerThreads, "Number of threads in the QueryRunner thread pool.") \
    M(QueryRunnerThreadsActive, "Number of threads in the QueryRunner thread pool running a task.") \
    M(QueryRunnerThreadsScheduled, "Number of queued or active jobs in the QueryRunner thread pool.") \
    M(AsynchronousInsertQueueSize, "Number of pending tasks in the AsynchronousInsert queue.") \
    M(AsynchronousInsertQueueBytes, "Number of pending bytes in the AsynchronousInsert queue.") \
    M(StartupSystemTablesThreads, "Number of threads in the StartupSystemTables thread pool.") \
    M(StartupSystemTablesThreadsActive, "Number of threads in the StartupSystemTables thread pool running a task.") \
    M(StartupSystemTablesThreadsScheduled, "Number of queued or active jobs in the StartupSystemTables thread pool.") \
    M(AggregatorThreads, "Number of threads in the Aggregator thread pool.") \
    M(AggregatorThreadsActive, "Number of threads in the Aggregator thread pool running a task.") \
    M(AggregatorThreadsScheduled, "Number of queued or active jobs in the Aggregator thread pool.") \
    M(DDLWorkerThreads, "Number of threads in the DDLWorker thread pool for ON CLUSTER queries.") \
    M(DDLWorkerThreadsActive, "Number of threads in the DDLWORKER thread pool for ON CLUSTER queries running a task.") \
    M(DDLWorkerThreadsScheduled, "Number of queued or active jobs in the DDLWORKER thread pool for ON CLUSTER queries.") \
    M(StorageDistributedThreads, "Number of threads in the StorageDistributed thread pool.") \
    M(StorageDistributedThreadsActive, "Number of threads in the StorageDistributed thread pool running a task.") \
    M(StorageDistributedThreadsScheduled, "Number of queued or active jobs in the StorageDistributed thread pool.") \
    M(DistributedInsertThreads, "Number of threads used for INSERT into Distributed.") \
    M(DistributedInsertThreadsActive, "Number of threads used for INSERT into Distributed running a task.") \
    M(DistributedInsertThreadsScheduled, "Number of queued or active jobs used for INSERT into Distributed.") \
    M(StorageS3Threads, "Number of threads in the StorageS3 thread pool.") \
    M(StorageS3ThreadsActive, "Number of threads in the StorageS3 thread pool running a task.") \
    M(StorageS3ThreadsScheduled, "Number of queued or active jobs in the StorageS3 thread pool.") \
    M(ObjectStorageS3Threads, "Number of threads in the S3ObjectStorage thread pool.") \
    M(ObjectStorageS3ThreadsActive, "Number of threads in the S3ObjectStorage thread pool running a task.") \
    M(ObjectStorageS3ThreadsScheduled, "Number of queued or active jobs in the S3ObjectStorage thread pool.") \
    M(ObjectStorageParallelListingThreads, "Number of threads in the object storage parallel listing thread pool.") \
    M(ObjectStorageParallelListingThreadsActive, "Number of threads in the object storage parallel listing thread pool running a task.") \
    M(ObjectStorageParallelListingThreadsScheduled, "Number of queued or active jobs in the object storage parallel listing thread pool.") \
    M(StorageObjectStorageThreads, "Number of threads in the remote table engines thread pools.") \
    M(StorageObjectStorageThreadsActive, "Number of threads in the remote table engines thread pool running a task.") \
    M(StorageObjectStorageThreadsScheduled, "Number of queued or active jobs in remote table engines thread pool.") \
    M(ObjectStorageAzureThreads, "Number of threads in the AzureObjectStorage thread pool.") \
    M(ObjectStorageAzureThreadsActive, "Number of threads in the AzureObjectStorage thread pool running a task.") \
    M(ObjectStorageAzureThreadsScheduled, "Number of queued or active jobs in the AzureObjectStorage thread pool.") \
    M(ObjectStorageGCSThreads, "Number of threads in the GCSObjectStorage thread pool.") \
    M(ObjectStorageGCSThreadsActive, "Number of threads in the GCSObjectStorage thread pool running a task.") \
    M(ObjectStorageGCSThreadsScheduled, "Number of queued or active jobs in the GCSObjectStorage thread pool.") \
    M(BuildVectorSimilarityIndexThreads, "Number of threads in the build vector similarity index thread pool.") \
    M(BuildVectorSimilarityIndexThreadsActive, "Number of threads in the build vector similarity index thread pool running a task.") \
    M(BuildVectorSimilarityIndexThreadsScheduled, "Number of queued or active jobs in the build vector similarity index thread pool.") \
    M(DistributedIndexAnalysisThreads, "Number of threads in the thread pool for distributed index analysis.") \
    M(DistributedIndexAnalysisThreadsActive, "Number of threads in the thread pool for distributed index analysis running a task.") \
    M(DistributedIndexAnalysisThreadsScheduled, "Number of queued or active jobs in the distributed index analysis thread pool.") \
    M(AIRequestThreads, "Number of threads in the AI request thread pool.") \
    M(AIRequestThreadsActive, "Number of threads in the AI request thread pool running a task.") \
    M(AIRequestThreadsScheduled, "Number of queued or active jobs in the AI request thread pool.") \
    M(ObjectStorageQueueRegisteredServers, "Number of registered servers in StorageS3(Azure)Queue")\
    M(IcebergCatalogThreads, "Number of threads in the IcebergCatalog thread pool.") \
    M(IcebergCatalogThreadsActive, "Number of threads in the IcebergCatalog thread pool running a task.") \
    M(IcebergCatalogThreadsScheduled, "Number of queued or active jobs in the IcebergCatalog thread pool.") \
    M(IcebergSchedulePoolTask, "Number of tasks in the background schedule pool for Iceberg tables.") \
    M(IcebergSchedulePoolSize, "Limit on number of tasks in the background schedule pool for Iceberg tables.") \
    M(IcebergCompactionThreads, "Number of threads in the IcebergCompaction thread pool.") \
    M(IcebergCompactionThreadsActive, "Number of threads in the IcebergCompaction thread pool running a task.") \
    M(IcebergCompactionThreadsScheduled, "Number of queued or active jobs in the IcebergCompaction thread pool.") \
    M(IcebergCompactionSnapshots, "Number of iceberg compactions.") \
    M(IcebergCompactionMerge, "Number of executing background Iceberg compaction merges.") \
    M(IcebergCompactionSourceFiles, "Number of input source files (data files and position delete files) participating in currently executing Iceberg compaction merges.") \
    M(IcebergCompactionCleanupTasks, "Number of Iceberg tables with the background task that expires their outdated snapshots and removes the files only these snapshots reference, enabled by `enable_cleanup_old_data_files_compaction`.") \
    M(ObjectStorageSharedLeases, "Number of keys, such as Iceberg snapshots being read, currently leased in object storage by the queries of this server.") \
    M(ObjectStorageExclusiveLeases, "Number of exclusive leases, such as the compaction of an Iceberg table, currently held in object storage by this server.") \
    M(ParallelWithQueryThreads, "Number of threads in the threadpool for processing PARALLEL WITH queries.") \
    M(ParallelWithQueryActiveThreads, "Number of active threads in the threadpool for processing PARALLEL WITH queries.") \
    M(ParallelWithQueryScheduledThreads, "Number of queued or active jobs in the threadpool for processing PARALLEL WITH queries.") \
    M(UDFDriverInvokerThreads, "Number of threads in thread pools servicing pipes of executable UDF driver commands.") \
    M(UDFDriverInvokerThreadsActive, "Number of active threads in thread pools servicing pipes of executable UDF driver commands.") \
    M(UDFDriverInvokerThreadsScheduled, "Number of queued or active jobs in thread pools servicing pipes of executable UDF driver commands.") \
    \
    M(DiskPlainRewritableAzureDirectoryMapSize, "Number of local-to-remote path entries in the 'plain_rewritable' in-memory map for AzureObjectStorage.") \
    M(DiskPlainRewritableAzureFileCount, "Number of file entries in the 'plain_rewritable' in-memory map for AzureObjectStorage.") \
    M(DiskPlainRewritableLocalDirectoryMapSize, "Number of local-to-remote path entries in the 'plain_rewritable' in-memory map for LocalObjectStorage.") \
    M(DiskPlainRewritableLocalFileCount, "Number of file entries in the 'plain_rewritable' in-memory map for LocalObjectStorage.") \
    M(DiskPlainRewritableS3DirectoryMapSize, "Number of local-to-remote path entries in the 'plain_rewritable' in-memory map for S3ObjectStorage.") \
    M(DiskPlainRewritableS3FileCount, "Number of file entries in the 'plain_rewritable' in-memory map for S3ObjectStorage.") \
    \
    M(MergeTreeFetchPartitionThreads, "Number of threads for ALTER TABLE FETCH PARTITION") \
    M(MergeTreeFetchPartitionThreadsActive, "Number of threads for ALTER TABLE FETCH PARTITION fetching part") \
    M(MergeTreeFetchPartitionThreadsScheduled, "Number of queued or active part fetches in ALTER TABLE FETCH PARTITION") \
    M(MergeTreePartsLoaderThreads, "Number of threads in the MergeTree parts loader thread pool.") \
    M(MergeTreePartsLoaderThreadsActive, "Number of threads in the MergeTree parts loader thread pool running a task.") \
    M(MergeTreePartsLoaderThreadsScheduled, "Number of queued or active jobs in the MergeTree parts loader thread pool.") \
    M(SharedMergeTreeCacheHintsThreads, "Number of threads in the thread pool that fills the disk metadata cache of SharedMergeTree parts at table startup.") \
    M(SharedMergeTreeCacheHintsThreadsActive, "Number of threads in the SharedMergeTree metadata cache hints thread pool running a task.") \
    M(SharedMergeTreeCacheHintsThreadsScheduled, "Number of queued or active jobs in the SharedMergeTree metadata cache hints thread pool.") \
    M(MergeTreeOutdatedPartsLoaderThreads, "Number of threads in the threadpool for loading Outdated data parts.") \
    M(MergeTreeOutdatedPartsLoaderThreadsActive, "Number of active threads in the threadpool for loading Outdated data parts.") \
    M(MergeTreeOutdatedPartsLoaderThreadsScheduled, "Number of queued or active jobs in the threadpool for loading Outdated data parts.") \
    M(MergeTreeUnexpectedPartsLoaderThreads, "Number of threads in the threadpool for loading Unexpected data parts.") \
    M(MergeTreeUnexpectedPartsLoaderThreadsActive, "Number of active threads in the threadpool for loading Unexpected data parts.") \
    M(MergeTreeUnexpectedPartsLoaderThreadsScheduled, "Number of queued or active jobs in the threadpool for loading Unexpected data parts.") \
    M(MergeTreePartsCleanerThreads, "Number of threads in the MergeTree parts cleaner thread pool.") \
    M(MergeTreePartsCleanerThreadsActive, "Number of threads in the MergeTree parts cleaner thread pool running a task.") \
    M(MergeTreePartsCleanerThreadsScheduled, "Number of queued or active jobs in the MergeTree parts cleaner thread pool.") \
    M(DatabaseReplicatedCreateTablesThreads, "Number of threads in the threadpool for table creation in DatabaseReplicated.") \
    M(DatabaseReplicatedCreateTablesThreadsActive, "Number of active threads in the threadpool for table creation in DatabaseReplicated.") \
    M(DatabaseReplicatedCreateTablesThreadsScheduled, "Number of queued or active jobs in the threadpool for table creation in DatabaseReplicated.") \
    M(IDiskCopierThreads, "Number of threads for copying data between disks of different types.") \
    M(IDiskCopierThreadsActive, "Number of threads for copying data between disks of different types running a task.") \
    M(IDiskCopierThreadsScheduled, "Number of queued or active jobs for copying data between disks of different types.") \
    M(SystemReplicasThreads, "Number of threads in the system.replicas thread pool.") \
    M(SystemDatabaseReplicasThreads, "Number of threads in the system.database_replicas thread pool.") \
    M(SystemReplicasThreadsActive, "Number of threads in the system.replicas thread pool running a task.") \
    M(SystemDatabaseReplicasThreadsActive, "Number of threads in the system.database_replicas thread pool running a task.") \
    M(SystemReplicasThreadsScheduled, "Number of queued or active jobs in the system.replicas thread pool.") \
    M(SystemDatabaseReplicasThreadsScheduled, "Number of queued or active jobs in the system.database_replicas thread pool.") \
    M(RestartReplicaThreads, "Number of threads in the RESTART REPLICA thread pool.") \
    M(RestartReplicaThreadsActive, "Number of threads in the RESTART REPLICA thread pool running a task.") \
    M(RestartReplicaThreadsScheduled, "Number of queued or active jobs in the RESTART REPLICA thread pool.") \
    M(QueryPipelineExecutorThreads, "Number of threads in the PipelineExecutor thread pool.") \
    M(QueryPipelineExecutorThreadsActive, "Number of threads in the PipelineExecutor thread pool running a task.") \
    M(QueryPipelineExecutorThreadsScheduled, "Number of queued or active jobs in the PipelineExecutor thread pool.") \
    M(MergeTreeSubcolumnsReaderThreads, "Number of threads in the thread pool used for subcolumns reading in MergeTree.") \
    M(MergeTreeSubcolumnsReaderThreadsActive, "Number of threads in the thread pool used for subcolumns reading in MergeTree running a task.") \
    M(MergeTreeSubcolumnsReaderThreadsScheduled, "Number of queued or active jobs in the thread pool used for subcolumns reading in MergeTree.") \
    M(MergeTreeIndexAnalysisThreads, "Number of threads in the thread pool used for the index analysis of MergeTree parts on stateless workers.") \
    M(MergeTreeIndexAnalysisThreadsActive, "Number of threads in the thread pool used for the index analysis of MergeTree parts on stateless workers running a task.") \
    M(MergeTreeIndexAnalysisThreadsScheduled, "Number of queued or active jobs in the thread pool used for the index analysis of MergeTree parts on stateless workers.") \
    M(FormatParsingThreads, "Number of threads in the thread pool used for parsing input.") \
    M(FormatParsingThreadsActive, "Number of threads in the thread pool used for parsing input running a task.") \
    M(FormatParsingThreadsScheduled, "Number of queued or active jobs in the thread pool used for parsing input.") \
    M(FormatEncodingThreads, "Number of threads in the thread pool used for encoding output.") \
    M(FormatEncodingThreadsActive, "Number of threads in the thread pool used for encoding output running a task.") \
    M(FormatEncodingThreadsScheduled, "Number of queued or active jobs in the thread pool used for encoding output.") \
    M(OutdatedPartsLoadingThreads, "Number of threads in the threadpool for loading Outdated data parts.") \
    M(OutdatedPartsLoadingThreadsActive, "Number of active threads in the threadpool for loading Outdated data parts.") \
    M(OutdatedPartsLoadingThreadsScheduled, "Number of queued or active jobs in the threadpool for loading Outdated data parts.") \
    M(FreezePartThreads, "Number of threads in the threadpool for freezing data parts.") \
    M(FreezePartThreadsActive, "Number of active threads in the threadpool for freezing data parts.") \
    M(FreezePartThreadsScheduled, "Number of queued or active jobs in the threadpool for freezing data parts.") \
    M(OptimizeFinalThreads, "Number of threads in the threadpool that assigns merges of all partitions for OPTIMIZE FINAL.") \
    M(OptimizeFinalThreadsActive, "Number of active threads in the threadpool that assigns merges of all partitions for OPTIMIZE FINAL.") \
    M(OptimizeFinalThreadsScheduled, "Number of queued or active jobs in the threadpool that assigns merges of all partitions for OPTIMIZE FINAL.") \
    M(PolygonDictionaryThreads, "Number of threads in the threadpool for polygon dictionaries.") \
    M(PolygonDictionaryThreadsActive, "Number of active threads in the threadpool for polygon dictionaries.") \
    M(PolygonDictionaryThreadsScheduled, "Number of queued or active jobs in the threadpool for polygon dictionaries.") \
    M(KeeperReadThreads, "Number of threads in the threadpool for keeper server reads.") \
    M(KeeperReadThreadsActive, "Number of active threads in the threadpool for keeper server reads.") \
    M(KeeperReadThreadsScheduled, "Number of queued or active jobs in the threadpool for keeper server reads. Meaningless metric, the actual read tasks on this thread pool are scheduled through a different mechanism.") \
    M(KeeperChangelogReadAheadThreads, "Number of threads in the threadpool for Keeper changelog read-ahead fill tasks.") \
    M(KeeperChangelogReadAheadThreadsActive, "Number of active threads in the threadpool for Keeper changelog read-ahead fill tasks.") \
    M(KeeperChangelogReadAheadThreadsScheduled, "Number of queued or active jobs in the threadpool for Keeper changelog read-ahead fill tasks.") \
    M(KeeperChangelogStartupReadThreads, "Number of threads in the threadpool for Keeper changelog parallel startup reads.") \
    M(KeeperChangelogStartupReadThreadsActive, "Number of active threads in the threadpool for Keeper changelog parallel startup reads.") \
    M(KeeperChangelogStartupReadThreadsScheduled, "Number of queued or active jobs in the threadpool for Keeper changelog parallel startup reads.") \
    M(KeeperSnapshotLoadThreads, "Number of threads in the threadpool for loading a Keeper snapshot.") \
    M(KeeperSnapshotLoadThreadsActive, "Number of threads in the threadpool for loading a Keeper snapshot running a task.") \
    M(KeeperSnapshotLoadThreadsScheduled, "Number of queued or active jobs in the threadpool for loading a Keeper snapshot.") \
    M(KeeperBlockCacheBytes, "Total size of blocks in the Keeper storage block cache, in bytes.") \
    M(KeeperBlockCacheBlocks, "Number of blocks in the Keeper storage block cache.") \
    M(AddressToLineCacheEntries, "Number of code addresses in the cache of resolved source locations (file:line:column) used for symbolizing stack traces in system.trace_log, system.errors and system.error_log.") \
    M(AddressToLineCacheBytes, "Approximate memory used by the cache of resolved source locations (file:line:column) used for symbolizing stack traces, in bytes.") \
    M(DistributedBytesToInsert, "Number of pending bytes to process for asynchronous insertion into Distributed tables. Number of bytes for every shard is summed.") \
    M(BrokenDistributedBytesToInsert, "Number of bytes for asynchronous insertion into Distributed tables that has been marked as broken. Number of bytes for every shard is summed.") \
    M(DistributedFilesToInsert, "Number of pending files to process for asynchronous insertion into Distributed tables. Number of files for every shard is summed.") \
    M(BrokenDistributedFilesToInsert, "Number of files for asynchronous insertion into Distributed tables that has been marked as broken. Number of files for every shard is summed.") \
    M(TablesToDropQueueSize, "Number of dropped tables, that are waiting for background data removal.") \
    M(MaxDDLEntryID, "Max processed DDL entry of DDLWorker.") \
    M(MaxPushedDDLEntryID, "Max DDL entry of DDLWorker that pushed to zookeeper.") \
    M(PartsTemporary, "The part is generating now, it is not in data_parts list.") \
    M(PartsPreCommitted, "Deprecated. See PartsPreActive.") \
    M(PartsCommitted, "Deprecated. See PartsActive.") \
    M(PartsPreActive, "The part is in data_parts, but not used for SELECTs.") \
    M(PartsActive, "Active data part, used by current and upcoming SELECTs.") \
    M(AttachedDatabase, "Active databases.") \
    M(AttachedTable, "Active tables.") \
    M(AttachedReplicatedTable, "Active replicated tables.") \
    M(AttachedSharedTable, "Active SharedMergeTree tables.") \
    M(AttachedView, "Active views.") \
    M(AttachedDictionary, "Active dictionaries.") \
    M(PartsOutdated, "Not active data part, but could be used by only current SELECTs, could be deleted after SELECTs finishes.") \
    M(PartsDeleting, "Not active data part with identity refcounter, it is deleting right now by a cleaner.") \
    M(PartsDeleteOnDestroy, "Part was moved to another disk and should be deleted in own destructor.") \
    M(PartsWide, "Wide parts.") \
    M(PartsCompact, "Compact parts.") \
    M(MMappedFiles, "Total number of mmapped files.") \
    M(MMappedFileBytes, "Sum size of mmapped file regions.") \
    M(FiberStacks, "Number of currently allocated fiber stacks (fibers are used for asynchronous communication with remote replicas).") \
    M(FiberStackBytes, "Sum size of currently allocated fiber stacks.") \
    M(AsynchronousReadWait, "Number of threads waiting for asynchronous read.") \
    M(PendingAsyncInsert, "Number of asynchronous inserts that are waiting for flush.") \
    M(KafkaConsumers, "Number of active Kafka consumers") \
    M(KafkaConsumersWithAssignment, "Number of active Kafka consumers which have some partitions assigned.") \
    M(KafkaProducers, "Number of active Kafka producer created") \
    M(KafkaBackgroundReads, "Number of background reads currently working (populating materialized views from Kafka)") \
    M(KafkaConsumersInUse, "Number of consumers which are currently used by direct or background reads") \
    M(KafkaWrites, "Number of currently running inserts to Kafka") \
    M(KafkaAssignedPartitions, "Number of partitions Kafka tables currently assigned to") \
    M(FilesystemCacheReadBuffers, "Number of active cache buffers") \
    M(CacheFileSegments, "Number of existing cache file segments") \
    M(CacheDetachedFileSegments, "Number of existing detached cache file segments") \
    M(FilesystemCacheSize, "Filesystem cache size in bytes") \
    M(FilesystemCacheSizeLimit, "Filesystem cache size limit in bytes") \
    M(FilesystemCacheElements, "Filesystem cache elements (file segments)") \
    M(FilesystemCachePriorityQueueElements, "Total number of entries in the filesystem cache priority queue, including invalidated entries pending removal") \
    M(FilesystemCacheInvalidatedElements, "Number of invalidated (zero size, pending removal) entries in the filesystem cache priority queue") \
    M(FilesystemCacheDownloadQueueElements, "Filesystem cache elements in download queue") \
    M(FilesystemCacheDelayedCleanupElements, "Filesystem cache elements in background cleanup queue") \
    M(FilesystemCacheHoldFileSegments, "Filesystem cache file segment which are currently hold as unreleasable") \
    M(FilesystemCacheKeys, "Number of keys in filesystem cache") \
    M(FilesystemCacheOvercommitUsers, "Number of users tracked by the overcommit filesystem cache eviction policy") \
    M(FilesystemCacheReserveThreads, "Threads number trying to reserve space in cache") \
    M(FilesystemCacheEvictionThreads, "Number of threads in the filesystem cache background eviction (removal) pool") \
    M(FilesystemCacheEvictionThreadsActive, "Number of threads in the filesystem cache background eviction pool running a task") \
    M(FilesystemCacheEvictionThreadsScheduled, "Number of queued or active jobs in the filesystem cache background eviction pool") \
    M(FilesystemCacheCleanupHelperThreads, "Number of helper threads in the filesystem cache background cleanup, which removes the keys without file segments from the cache metadata and from disk, and the empty key directories found at startup") \
    M(FilesystemCacheCleanupHelperThreadsActive, "Number of helper threads in the filesystem cache background cleanup running a task") \
    M(FilesystemCacheCleanupHelperThreadsScheduled, "Number of queued or active jobs of the helper threads in the filesystem cache background cleanup") \
    M(FilesystemCacheDropCacheThreads, "Number of threads in the filesystem cache pool for parallel keys removal on SYSTEM DROP FILESYSTEM CACHE") \
    M(FilesystemCacheDropCacheThreadsActive, "Number of threads in the filesystem cache keys removal pool running a task") \
    M(FilesystemCacheDropCacheThreadsScheduled, "Number of queued or active jobs in the filesystem cache keys removal pool") \
    M(AsyncInsertCacheSize, "Number of async insert hash id in cache") \
    M(IcebergMetadataFilesCacheBytes, "Size of the Iceberg metadata cache in bytes") \
    M(IcebergMetadataFilesCacheFiles, "Number of cached files in the Iceberg metadata cache") \
    M(IcebergRESTCatalogWarehouseCacheSize, "Size of the warehouse cache of the Iceberg REST catalog server. Each warehouse counts as 1") \
    M(IcebergRESTCatalogWarehouseCacheEntries, "Number of warehouses in the warehouse cache of the Iceberg REST catalog server") \
    M(PaimonMetadataFilesCacheBytes, "Size of the Paimon metadata cache in bytes") \
    M(PaimonMetadataFilesCacheFiles, "Number of cached files in the Paimon metadata cache") \
    M(ParquetMetadataCacheBytes, "Size of the Parquet metadata cache in bytes") \
    M(ParquetMetadataCacheFiles, "Number of cached files in the Parquet metadata cache") \
    M(VortexMetadataCacheBytes, "Size of the cache of Vortex file footers in bytes") \
    M(VortexMetadataCacheFiles, "Number of files in the cache of Vortex file footers") \
    M(AvroSchemaCacheBytes, "Size of the Avro schema cache in bytes") \
    M(AvroSchemaCacheCells, "Number of cached Avro schemas, including both registered and fetched schemas.") \
    M(AvroSchemaRegistryCacheBytes, "Size of the Avro schema registry cache in bytes") \
    M(AvroSchemaRegistryCacheCells, "Number of entries in Avro schema registry cache") \
    M(HiveFilesCacheBytes, "Size of the hive cache in bytes") \
    M(HiveFilesCacheFiles, "Number of cached files in the hive cache") \
    M(HiveMetadataFilesCacheBytes, "Size of the hive metadata cache in bytes") \
    M(HiveMetadataFilesCacheFiles, "Number of cached files in the hive metadata cache") \
    M(VectorSimilarityIndexCacheBytes, "Size of the vector similarity index cache in bytes") \
    M(VectorSimilarityIndexCacheCells, "Number of entries in the vector similarity index cache") \
    M(TextIndexTokensCacheBytes, "Size of the text index tokens cache in bytes") \
    M(TextIndexTokensCacheCells, "Number of entries in the text index tokens cache") \
    M(TextIndexHeaderCacheBytes, "Size of the text index header cache in bytes") \
    M(TextIndexHeaderCacheCells, "Number of entries in text index header cache") \
    M(TextIndexPostingsCacheBytes, "Size of the text index posting lists cache in bytes") \
    M(TextIndexPostingsCacheCells, "Number of entries in the text index posting lists cache") \
    M(PointInPolygonCacheBytes, "Size in bytes of the cache of preprocessed constant polygons for the `pointInPolygon` function") \
    M(PointInPolygonCacheCells, "Number of preprocessed constant polygons in the cache for the `pointInPolygon` function") \
    M(PointInPolygonCacheSizeLimit, "Maximum size in bytes of the cache of preprocessed constant polygons for the `pointInPolygon` function (the applied value of the `point_in_polygon_cache_size` server setting)") \
    M(ExternalSetCacheBytes, "Total size, in bytes, of the blocks held in the caches of `IN` sets in external memory") \
    M(ExternalSetCacheCells, "Total number of blocks held in the caches of `IN` sets in external memory") \
    M(DNSHostsCacheBytes, "Size of the DNS hosts cache in bytes") \
    M(DNSHostsCacheSize, "Number of cached DNS hosts") \
    M(DNSAddressesCacheBytes, "Size of the DNS addresses cache in bytes") \
    M(DNSAddressesCacheSize, "Number of cached DNS addresses") \
    M(MarkCacheBytes, "Total size of mark cache in bytes") \
    M(MarkCacheFiles, "Total number of mark files cached in the mark cache") \
    M(UniqueKeyIndexCacheBytes, "Total size of UNIQUE KEY index cache in bytes") \
    M(UniqueKeyIndexCacheEntries, "Total number of UNIQUE KEY index blocks cached") \
    M(DeleteBitmapCacheBytes, "Total size of the UNIQUE KEY delete-bitmap cache in bytes") \
    M(DeleteBitmapCacheEntries, "Total number of UNIQUE KEY delete bitmaps cached") \
    M(UniqueKeySSTReaderCacheBytes, "Total size of the UNIQUE KEY SST reader cache in bytes") \
    M(UniqueKeySSTReaderCacheEntries, "Total number of UNIQUE KEY SST readers cached") \
    M(NamedCollection, "Number of named collections") \
    M(PrimaryIndexCacheBytes, "Total size of primary index cache in bytes. Holds primary-key indices loaded on demand when `primary_key_lazy_load=1` and `use_primary_key_cache=1`. When the dedicated MergeTree metadata arena pool is enabled (`jemalloc_merge_tree_arenas` > 0 with jemalloc), the index columns are allocated there (`jemalloc.mergetree_arena.*`) even when owned by this cache. NEVER overlaps with `system.parts.primary_key_bytes_in_memory[_allocated]` — a part's index lives either in this cache (counted here) or in the part itself (counted there); never both. To get total primary-index memory across all parts, sum the two.") \
    M(PrimaryIndexCacheFiles, "Total number of index files cached in the primary index cache") \
    M(StatisticsCacheBytes, "Total size of the statistics cache in bytes. Holds the column statistics of data parts of MergeTree tables, one entry per part and column.") \
    M(StatisticsCacheCells, "Total number of entries (one per data part and column) in the statistics cache") \
    M(PageCacheBytes, "Total size of userspace page cache in bytes") \
    M(PageCacheCells, "Total number of entries in the userspace page cache") \
    M(UncompressedCacheBytes, "Total size of uncompressed cache in bytes. Uncompressed cache does not usually improve the performance and should be mostly avoided") \
    M(UncompressedCacheCells, "Total number of entries in the uncompressed cache. Each entry represents a decompressed block of data. Uncompressed cache does not usually improve performance and should be mostly avoided") \
    M(ColumnsCacheBytes, "Total size of columns cache in bytes. The columns cache stores deserialized columns from MergeTree tables to avoid repeated decompression and deserialization.") \
    M(ColumnsCacheEntries, "Total number of entries in the columns cache.") \
    M(ColumnsCacheSizeLimit, "The size limit of the columns cache in bytes currently in effect. It is lowered below the configured `columns_cache_size` while the rest of the server is short of memory, and raised back towards it once that usage subsides, see `columns_cache_free_memory_ratio`.") \
    M(IndexMarkCacheBytes, "Total size of mark cache for secondary indices in bytes") \
    M(IndexMarkCacheFiles, "Total number of mark files cached in the mark cache for secondary indices") \
    M(IndexUncompressedCacheBytes, "Total size of uncompressed cache in bytes for secondary indices. Uncompressed cache does not usually improve the performance and should be mostly avoided") \
    M(IndexUncompressedCacheCells, "Total number of entries in the uncompressed cache for secondary indices. Each entry represents a decompressed block of data. Uncompressed cache does not usually improve performance and should be mostly avoided") \
    M(MMapCacheCells, "The number of files opened with `mmap` (mapped in memory). This is used for queries with the setting `local_filesystem_read_method` set to  `mmap`. The files opened with `mmap` are kept in the cache to avoid costly TLB flushes.") \
    M(QueryCacheBytes, "Total size of the query cache in bytes") \
    M(QueryCacheEntries, "Total number of entries in the query cache") \
    M(QueryConditionCacheBytes, "Total size of the query condition cache in bytes") \
    M(QueryConditionCacheEntries, "Total number of entries in the query condition cache") \
    M(AICallResultCacheBytes, "Total size of the AI call result cache in bytes") \
    M(AICallResultCacheCells, "Total number of entries in the AI call result cache") \
    M(EncryptionHeaderCacheBytes, "Total size of the encryption header cache in bytes") \
    M(EncryptionHeaderCacheEntries, "Total number of entries in the encryption header cache") \
    M(TimeSeriesMetricFamiliesDeduplicationCacheEntries, "Number of entries in the deduplication caches of the metric families tables of TimeSeries tables") \
    M(TimeSeriesMetricFamiliesDeduplicationCacheBytes, "Approximate size in bytes of the deduplication caches of the metric families tables of TimeSeries tables") \
    M(TimeSeriesTagsDeduplicationCacheEntries, "Number of entries in the deduplication caches of the tags tables of TimeSeries tables") \
    M(TimeSeriesTagsDeduplicationCacheBytes, "Approximate size in bytes of the deduplication caches of the tags tables of TimeSeries tables") \
    M(CompiledExpressionCacheBytes, "Reserved page-block capacity (rounded up to whole pages with a 2x over-provisioning factor) held by `JITModuleMemoryManager` for executable/data sections of cached JIT-compiled functions. NOT the actual bytes of machine code in use (that's smaller). Allocated via `posix_memalign`, which is intercepted into jemalloc, so this is accounted within the dedicated JIT arena and is a subset of `jemalloc.jit_arena.active_bytes`.") \
    M(CompiledExpressionCacheCount, "Total entries in the cache of JIT-compiled machine code.") \
    M(GPUExpressionKernelCacheBytes, "Bytes of the PTX of the kernels that the GPU engine compiled for expressions and keeps loaded on the device.") \
    M(GPUExpressionKernelCacheCount, "Kernels that the GPU engine compiled for expressions and keeps loaded on the device.") \
    M(SerializationCacheBytesInMemoryAllocated, "Total size of the serialization cache in bytes including keys and overhead from empty slots") \
    M(SerializationCacheBytesInMemory, "Total size of the serialization cache in bytes including only the values") \
    M(SerializationCacheCount, "Total number of entries in the serialization cache") \
    M(MergeJoinBlocksCacheBytes, "Total bytes used for cached blocks in MergeJoin") \
    M(MergeJoinBlocksCacheCount, "Total cached blocks in MergeJoin") \
    M(BcryptCacheBytes, "Total size of the bcrypt authentication cache in bytes") \
    M(BcryptCacheSize, "Total number of entries in the bcrypt authentication cache") \
    M(ColumnsDescriptionsCacheSize, "Size of ColumnsDescriptions cache (per-table cache)") \
    M(SharedPartSerializationsCacheSize, "Number of distinct serializations maps shared across data parts (sum over per-table caches)") \
    M(SharedPartSerializationGroupsCacheSize, "Number of distinct per-column serialization groups shared across data parts (sum over per-table caches)") \
    M(SharedPartColumnsSubstreamsCacheSize, "Number of distinct columns substreams lists shared across data parts (sum over per-table caches)") \
    M(SharedPartColumnSubstreamsEntriesCacheSize, "Number of distinct per-column substream entries shared across data parts (sum over per-table caches)") \
    M(S3Requests, "S3 requests count") \
    M(KeeperAliveConnections, "Number of alive connections") \
    M(KeeperRaftThreadsWaitingForLogsPreprocessing, "Number of Raft event loop threads waiting for the local log entries to be preprocessed after startup. The Raft event loop also runs the listener, the election and heartbeat timers and every RPC completion, so this should stay at zero or one.") \
    M(KeeperOutstandingRequests, "Number of outstanding requests") \
    M(KeeperTTLNodes, "Number of nodes with a TTL set currently stored in Keeper.") \
    M(KeeperContainerNodes, "Number of container nodes currently stored in Keeper.") \
    M(ThreadsInOvercommitTracker, "Number of waiting threads inside of OvercommitTracker") \
    M(IOUringPendingEvents, "Number of io_uring SQEs waiting to be submitted") \
    M(IOUringInFlightEvents, "Number of io_uring SQEs in flight") \
    M(ReadTaskRequestsSent, "The current number of callback requests in flight from the remote server back to the initiator server to choose the read task (for s3Cluster table function and similar). Measured on the remote server side.") \
    M(MergeTreeReadTaskRequestsSent, "The current number of callback requests in flight from the remote server back to the initiator server to choose the read task (for MergeTree tables). Measured on the remote server side.") \
    M(MergeTreeAllRangesAnnouncementsSent, "The current number of announcement being sent in flight from the remote server to the initiator server about the set of data parts (for MergeTree tables). Measured on the remote server side.") \
    M(CreatedTimersInQueryProfiler, "Number of Created thread local timers in QueryProfiler") \
    M(ActiveTimersInQueryProfiler, "Number of Active thread local timers in QueryProfiler") \
    M(RefreshableViews, "Number materialized views with periodic refreshing (REFRESH)") \
    M(RefreshingViews, "Number of materialized views currently executing a refresh") \
    M(StorageBufferFlushThreads, "Number of threads for background flushes in StorageBuffer") \
    M(StorageBufferFlushThreadsActive, "Number of threads for background flushes in StorageBuffer running a task") \
    M(StorageBufferFlushThreadsScheduled, "Number of queued or active threads for background flushes in StorageBuffer") \
    M(SharedMergeTreeThreads, "Number of threads in the thread pools in internals of SharedMergeTree") \
    M(SharedMergeTreeThreadsActive, "Number of threads in the thread pools in internals of SharedMergeTree running a task") \
    M(SharedMergeTreeThreadsScheduled, "Number of queued or active threads in the thread pools in internals of SharedMergeTree") \
    M(SharedMergeTreeBlobRefCounterNodes, "Number of blob reference-count nodes (one per data blob shared by 2+ blob-list parts) in the cluster-shared `_blob_manager/refcount` Keeper subtrees, measured periodically by the blob-manager stats task and summed over the server's Keeper-metadata disks.") \
    M(SharedMergeTreeFetch, "Number of fetches in progress") \
    M(SharedMergeTreeAssignedCurrentParts, "Number of parts locked by merge or mutation") \
    M(SharedMergeTreeOutdatedPartsInKeeper, "How many outdated part records stored in keeper") \
    M(SharedMergeTreeCondemnedPartsInKeeper, "How many condemned part records stored in keeper") \
    M(SharedMergeTreeBrokenCondemnedPartsInKeeper, "How many broken condemned part records stored in keeper") \
    M(SharedMergeTreeMaxActiveReplicas, "The maximum number of active replicas registered in Keeper") \
    M(SharedMergeTreeMaxInactiveReplicas, "The maximum number of inactive replicas registered in Keeper") \
    M(SharedMergeTreeMaxReplicas, "The maximum number of replicas registered in Keeper across all tables. Note it might not be a sum of SharedMergeTreeMaxActiveReplicas and SharedMergeTreeMaxInactiveReplicas") \
    M(SharedMergeTreeMinActiveReplicas, "The minimum number of active replicas registered in Keeper") \
    M(SharedMergeTreeMinInactiveReplicas, "The minimum number of inactive replicas registered in Keeper") \
    M(SharedMergeTreeMinReplicas, "The minimum number of replicas registered in Keeper across all tables. Note it might not be a sum of SharedMergeTreeMinActiveReplicas and SharedMergeTreeMinInactiveReplicas") \
    M(SharedMergeTreeMinPartitions, "The minimum number of partitions registered in Keeper across all SharedMergeTree tables") \
    M(SharedMergeTreeMaxPartitions, "The maximum number of partitions registered in Keeper across all SharedMergeTree tables") \
    M(SharedMergeTreePartsUpdateLeaderLocksHeld, "Parts update leader locks held or being acquired by this replica, one per SharedMergeTree table where it is the leader") \
    M(CacheWarmerBytesInProgress, "Total size of remote file segments waiting to be asynchronously loaded into filesystem cache.") \
    M(DistrCacheOpenedConnections, "Number of open connections to Distributed Cache") \
    M(DistrCacheSharedLimitCount, "Number of opened connections according to DistributedCache::ConnectionPool::SharedLimit") \
    M(DistrCacheUsedConnections, "Number of currently used connections to Distributed Cache") \
    M(DistrCacheUsedConnectionsForQueries, "Number of currently used connections to Distributed Cache that are held by queries") \
    M(DistrCacheUsedConnectionsForBackgroundOperations, "Number of currently used connections to Distributed Cache that are held by merges, mutations and other work outside of a query") \
    M(DistrCacheAllocatedConnections, "Number of currently allocated connections to Distributed Cache connection pool") \
    M(DistrCacheBorrowedConnections, "Number of currently borrowed connections to Distributed Cache connection pool") \
    M(DistrCacheTemporaryDataConnectionsBypassingPool, "Distributed Cache client metric. Number of connections opened by temporary data bypassing the connection pool") \
    M(DistrCacheReadRequests, "Number of executed Read requests to Distributed Cache") \
    M(DistrCacheWriteRequests, "Number of executed Write requests to Distributed Cache") \
    M(DistrCacheWriteBuffers, "Number of distributed cache write buffers") \
    M(DistrCacheReadBuffers, "Number of distributed cache read buffers") \
    M(DistrCacheServerConnections, "Number of open connections to ClickHouse server from Distributed Cache") \
    M(DistrCacheRegisteredServers, "Number of distributed cache registered servers") \
    M(DistrCacheRegisteredServersCurrentAZ, "Number of distributed cache registered servers in current az") \
    M(DistrCacheServerS3CachedClients, "Number of distributed cache S3 cached clients") \
    M(DistrCacheServerRegistryConnections, "Number of client connections listed in the distributed cache server's registry, the ones marked for closing included") \
    M(DistrCacheServerClientsSlowingDown, "Number of distributed cache clients whose slow-down window is open, as of the last stuck-request scan") \
    M(DistrCacheServerStuckRequests, "Number of in-flight distributed cache server requests that made no progress for at least `distributed_cache_stuck_request_no_progress_timeout_ms`, or ran past `distributed_cache_max_request_processing_time_ms` without ending itself within one scan interval, as of the last stuck-request scan") \
    M(DistrCacheServerCommittedTemporaryFiles, "Number of committed temporary files owned by this distributed cache server process") \
    M(DistrCacheServerCommittedTemporaryFilesBytes, "Total size in bytes of committed temporary files owned by this distributed cache server process") \
    M(DistrCacheTemporaryDataServers, "Number of servers with committed temporary data") \
    M(DistrCacheTemporaryDataActiveIds, "Number of active committed temporary-data IDs") \
    \
    M(SchedulerIOReadScheduled, "Number of IO reads are being scheduled currently") \
    M(SchedulerIOWriteScheduled, "Number of IO writes are being scheduled currently") \
    \
    M(StorageConnectionsStored, "Total count of sessions stored in the session pool for storages") \
    M(StorageConnectionsTotal, "Total count of all sessions: stored in the pool and actively used right now for storages") \
    \
    M(DiskConnectionsStored, "Total count of sessions stored in the session pool for disks") \
    M(DiskConnectionsTotal, "Total count of all sessions: stored in the pool and actively used right now for disks") \
    \
    M(AmberConnectionsStored, "Total count of sessions stored in the session pool for Amber") \
    M(AmberConnectionsTotal, "Total count of all sessions: stored in the pool and actively used right now for Amber") \
    \
    M(BlobKillerThreads, "Number of threads in the thread pool of the object storage disk background removal process") \
    M(BlobKillerThreadsActive, "Number of threads in the thread pool of the object storage disk background removal process running a task") \
    M(BlobKillerThreadsScheduled, "Number of queued or active tasks in the thread pool of the object storage disk background removal process") \
    M(BlobCopierThreads, "Number of threads in the thread pool of the object storage disk background replication process") \
    M(BlobCopierThreadsActive, "Number of threads in the thread pool of the object storage disk background replication process running a task") \
    M(BlobCopierThreadsScheduled, "Number of queued or active tasks in the thread pool of the object storage disk background replication process") \
    M(DiskObjectStorageCopyObjectThreads, "Number of threads in the thread pool used to parallelize copyObjectToAnotherObjectStorage calls inside object storage disk transactions") \
    M(DiskObjectStorageCopyObjectThreadsActive, "Number of threads in the disk object storage copy thread pool running a task") \
    M(DiskObjectStorageCopyObjectThreadsScheduled, "Number of queued or active tasks in the disk object storage copy thread pool") \
    \
    M(HTTPConnectionsStored, "Total count of sessions stored in the session pool for http hosts") \
    M(HTTPConnectionsTotal, "Total count of all sessions: stored in the pool and actively used right now for http hosts") \
    \
    M(AddressesActive, "Total count of addresses which are used for creation connections with connection pools") \
    M(AddressesBanned, "Total count of addresses which are banned as faulty for creation connections with connection pools")   \
    \
    M(FilteringMarksWithPrimaryKey, "Number of threads currently doing filtering of mark ranges by the primary key") \
    M(FilteringMarksWithSecondaryKeys, "Number of threads currently doing filtering of mark ranges by secondary keys") \
    \
    M(ConcurrencyControlScheduled, "Total number of CPU slot requests are being scheduled currently") \
    M(ConcurrencyControlAcquired, "Total number of acquired CPU slots") \
    M(ConcurrencyControlAcquiredNonCompeting, "Total number of acquired CPU slots that are not considered competing (the first thread if fair_round_robin scheduler is in use)") \
    M(ConcurrencyControlSoftLimit, "Value of soft limit on number of CPU slots") \
    M(ConcurrencyControlPreempted, "Total number of preempted threads waiting for CPU slot") \
    M(ConcurrencyControlParked, "Current number of threads that have parked (released) their CPU slot for a non-CPU wait, such as blocking I/O or having no task to run") \
    \
    M(ConcurrentQueryScheduled, "Total number of query slot requests are being scheduled currently") \
    M(ConcurrentQueryAcquired, "Total number of acquired query slots") \
    \
    M(MemoryReservationApproved, "Total number of currently allocated (approved) bytes for memory reservations") \
    M(MemoryReservationDemand, "Total number of outstanding increase request bytes for memory reservations") \
    M(MemoryReservationReclaimable, "Total number of reclaimable memory") \
    \
    M(DiskS3NoSuchKeyErrors, "The number of `NoSuchKey` errors that occur when reading data from S3 cloud storage through ClickHouse disks.") \
    \
    M(SharedCatalogStateApplicationThreads, "Number of threads in the threadpool for state application in Shared Catalog.") \
    M(SharedCatalogStateApplicationThreadsActive, "Number of active threads in the threadpool for state application in Shared Catalog.") \
    M(SharedCatalogStateApplicationThreadsScheduled, "Number of queued or active jobs in the threadpool for state application in Shared Catalog.") \
    \
    M(SharedCatalogDropLocalThreads, "Number of threads in the threadpool for drop of local tables in Shared Catalog.") \
    M(SharedCatalogDropLocalThreadsActive, "Number of active threads in the threadpool for drop of local tables in Shared Catalog.") \
    M(SharedCatalogDropLocalThreadsScheduled, "Number of queued or active jobs in the threadpool for drop of local tables in Shared Catalog.") \
    \
    M(SharedCatalogDropZooKeeperThreads, "Number of threads in the threadpool for drop of object in ZooKeeper in Shared Catalog.") \
    M(SharedCatalogDropZooKeeperThreadsActive, "Number of active threads in the threadpool for drop of object in ZooKeeper in Shared Catalog.") \
    M(SharedCatalogDropZooKeeperThreadsScheduled, "Number of queued or active jobs in the threadpool for drop of object in ZooKeeper in Shared Catalog.") \
    \
    M(CoordinatedMergesCoordinatorRunningMerges, "Number of running merges visible for merge coordinator.") \
    M(CoordinatedMergesCoordinatorAssignedMerges, "Number of assigned merges in merge coordinator state.") \
    M(CoordinatedMergesWorkerAssignedMerges, "Number of assigned merges in merge worker state.") \
    \
    M(SharedDatabaseCatalogTablesInLocalDropDetachQueue, "Number of tables in the queue for local drop or detach in Shared Catalog.") \
    \
    M(SharedCatalogDropDetachLocalTablesErrors, "Number of errors that occurred when attempting to drop or detach local tables in Shared Catalog.") \
    \
    M(SharedCatalogNumberOfObjectsInState, "Number of objects in the current state of Shared Catalog.") \
    \
    M(MetadataFromKeeperCacheObjects, "Number of objects in disk metadata cache.") \
    \
    M(LicenseRemainingSeconds, "Remaining seconds of the license validity period.") \
    \
    M(StartupScriptsExecutionState, "State of startup scripts execution: 0 = not finished, 1 = success, 2 = failure.") \
    \
    M(IsServerShuttingDown, "Indicates if the server is shutting down: 0 = no, 1 = yes") \
    \
    M(StatelessWorkerThreads, "Number of threads in the stateless worker thread pool.") \
    M(StatelessWorkerThreadsActive, "Number of threads in the stateless worker thread pool running a task.") \
    M(StatelessWorkerThreadsScheduled, "Number of queued or active jobs in the stateless worker thread pool.") \
    M(StatelessWorkerProbeThreads, "Number of threads in the pool that checks whether newly leased stateless workers are reachable.") \
    M(StatelessWorkerProbeThreadsActive, "Number of threads in the pool that checks whether newly leased stateless workers are reachable, running a check.") \
    M(StatelessWorkerProbeThreadsScheduled, "Number of queued or running reachability checks of newly leased stateless workers.") \
    M(StatelessWorkerDiscoveryClientThreads, "Number of threads in the pool that sends lease requests to the stateless worker discovery service.") \
    M(StatelessWorkerDiscoveryClientThreadsActive, "Number of threads in the pool that sends lease requests to the stateless worker discovery service, running a request.") \
    M(StatelessWorkerDiscoveryClientThreadsScheduled, "Number of queued or running lease requests to the stateless worker discovery service.") \
    M(StatelessWorkerInUse, "Number of stateless workers currently in use by running queries.") \
    M(StatelessWorkerIdle, "Number of stateless workers currently held by the server but not used by any running query.") \
    M(StatelessWorkerServerActiveTasks, "Number of query execution tasks currently active on a stateless worker (accepted from a tenant and not yet released).") \
    M(StatelessWorkerDiscoveryFreeWorkers, "Number of stateless workers that are registered and available to be leased, as tracked by the stateless worker discovery service.") \
    M(StatelessWorkerDiscoveryLeasedWorkers, "Number of stateless workers currently leased to tenants, as tracked by the stateless worker discovery service.") \
    M(StatelessWorkerDiscoveryDyingWorkers, "Number of stateless workers that have been evicted and are awaiting removal, as tracked by the stateless worker discovery service.") \
    M(StatelessWorkerDiscoveryTenants, "Number of tenants registered with the stateless worker discovery service.") \
    M(ExchangeServerThreads, "Number of threads in the distributed exchange server handshake thread pool.") \
    M(ExchangeServerThreadsActive, "Number of threads in the distributed exchange server handshake thread pool running a task.") \
    M(ExchangeServerThreadsScheduled, "Number of queued or active jobs in the distributed exchange server handshake thread pool.") \
    M(TCPServerThreads, "Number of threads in the thread pool that serves the connections of the TCP-based listeners: native, HTTP, MySQL, PostgreSQL, interserver, Keeper and the other servers built on `TCPServer`, and the calls of the gRPC server.") \
    M(TCPServerThreadsActive, "Number of threads in the thread pool of the TCP-based listeners serving a connection or a gRPC call.") \
    M(TCPServerThreadsScheduled, "Number of queued or active jobs in the thread pool of the TCP-based listeners. A job serves one connection or one gRPC call, or ends at once if its listener stopped before it started.") \
    M(StreamingExchangeSinksWithFullSendQueue, "Number of streaming exchange sinks that take no chunks because their queue of packets waiting for the socket is full.") \
    M(ReadonlyDisks, "Number of disks that were marked as readonly during disk check.") \
    M(BrokenDisks, "Number of disks that were marked as broken during disk check.") \
    M(TaskTrackerThreads, "Number of threads used by the distributed query remote task tracker.") \
    M(TaskTrackerThreadsActive, "Number of threads in the distributed query remote task tracker thread pool running a task.") \
    M(TaskTrackerThreadsScheduled, "Number of queued or active jobs in the distributed query remote task tracker thread pool.") \
    M(DistributedPlanTaskDispatchThreads, "Number of threads that send the `start_tasks` batches of distributed queries to the stateless workers.") \
    M(DistributedPlanTaskDispatchThreadsActive, "Number of threads sending a `start_tasks` batch of a distributed query to a stateless worker.") \
    M(DistributedPlanTaskDispatchThreadsScheduled, "Number of queued or active jobs sending the `start_tasks` batches of distributed queries to the stateless workers.") \
    M(DropDistributedCacheThreads, "Number of threads in the threadpool for drop distributed cache query.") \
    M(DropDistributedCacheThreadsActive, "Number of active threads in the threadpool for drop distributed cache query.") \
    M(DropDistributedCacheThreadsScheduled, "Number of queued or active jobs in the threadpool for drop distributed cache.") \
    \
    M(S3CachedCredentialsProviders, "Total number of cached credentials providers") \
    \
    M(MergeTreeSnapshotCommitThreads, "Number of threads used to commit snapshot") \
    M(MergeTreeSnapshotCommitThreadsActive, "Number of active threads used to commit snapshot") \
    M(MergeTreeSnapshotCommitThreadsScheduled, "Number of scheduled threads used to commit snapshot") \


#ifdef APPLY_FOR_EXTERNAL_METRICS
    #define APPLY_FOR_METRICS(M) APPLY_FOR_BUILTIN_METRICS(M) APPLY_FOR_EXTERNAL_METRICS(M)
#else
    #define APPLY_FOR_METRICS(M) APPLY_FOR_BUILTIN_METRICS(M)
#endif


namespace CurrentMetrics
{
    /// Compiled without LTO in ThinLTO builds (see src/CMakeLists.txt): keep this file to the list of metrics and its data.
    #define M(NAME, DOCUMENTATION) extern const Metric NAME = Metric(__COUNTER__);
        APPLY_FOR_METRICS(M)
    #undef M
    constexpr Metric END = Metric(__COUNTER__);

    /// +1 to allow using END as a placeholder
    std::atomic<Value> values[END + 1] {};    /// Global variable, initialized by zeros.

    #pragma clang diagnostic push
    #pragma clang diagnostic ignored "-Woverlength-strings"

    static constexpr char names_data[] =
    #define M(NAME, DOCUMENTATION) #NAME "\0"
        APPLY_FOR_METRICS(M)
    #undef M
        "";

    static constexpr PackedStrings<END> names{names_data, {
    #define M(NAME, DOCUMENTATION) sizeof(#NAME),
        APPLY_FOR_METRICS(M)
    #undef M
    }};

    static constexpr char docs_data[] =
    #define M(NAME, DOCUMENTATION) DOCUMENTATION "\0"
        APPLY_FOR_METRICS(M)
    #undef M
        "";

    static constexpr PackedStrings<END> docs{docs_data, {
    #define M(NAME, DOCUMENTATION) sizeof(DOCUMENTATION),
        APPLY_FOR_METRICS(M)
    #undef M
    }};

    #pragma clang diagnostic pop

    std::string_view getName(Metric event)
    {
        return names[event];
    }

    std::string_view getDocumentation(Metric event)
    {
        return docs[event];
    }

    extern const Metric num_metrics = END;
}

#undef APPLY_FOR_METRICS
