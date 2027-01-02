#include <Common/DimensionalMetrics.h>
#include <Common/HistogramMetrics.h>
#include <Common/ProfileEvents.h>
#include <Common/CurrentMetrics.h>

/// Events which are useful for Keeper.
/// New events should be added manually.
#define APPLY_FOR_KEEPER_PROFILE_EVENTS(M) \
    M(FileOpen) \
    M(Seek) \
    M(ReadBufferFromFileDescriptorRead) \
    M(ReadBufferFromFileDescriptorReadFailed) \
    M(ReadBufferFromFileDescriptorReadBytes) \
    M(WriteBufferFromFileDescriptorWrite) \
    M(WriteBufferFromFileDescriptorWriteFailed) \
    M(WriteBufferFromFileDescriptorWriteBytes) \
    M(FileSync) \
    M(DirectorySync) \
    M(FileSyncElapsedMicroseconds) \
    M(DirectorySyncElapsedMicroseconds) \
    M(ReadCompressedBytes) \
    M(CompressedReadBufferBlocks) \
    M(CompressedReadBufferBytes) \
    M(AIOWrite) \
    M(AIOWriteBytes) \
    M(AIORead) \
    M(AIOReadBytes) \
    M(IOBufferAllocs) \
    M(IOBufferAllocBytes) \
    M(ArenaAllocChunks) \
    M(ArenaAllocBytes) \
    M(CreatedReadBufferOrdinary) \
    M(CreatedReadBufferDirectIO) \
    M(CreatedReadBufferDirectIOFailed) \
    M(CreatedReadBufferMMap) \
    M(CreatedReadBufferMMapFailed) \
    M(DiskReadElapsedMicroseconds) \
    M(DiskWriteElapsedMicroseconds) \
    M(NetworkReceiveElapsedMicroseconds) \
    M(NetworkSendElapsedMicroseconds) \
    M(NetworkReceiveBytes) \
    M(NetworkSendBytes) \
\
    M(DiskS3GetRequestThrottlerCount) \
    M(DiskS3GetRequestThrottlerSleepMicroseconds) \
    M(DiskS3PutRequestThrottlerCount) \
    M(DiskS3PutRequestThrottlerSleepMicroseconds) \
    M(S3GetRequestThrottlerCount) \
    M(S3GetRequestThrottlerSleepMicroseconds) \
    M(S3PutRequestThrottlerCount) \
    M(S3PutRequestThrottlerSleepMicroseconds) \
    M(RemoteReadThrottlerBytes) \
    M(RemoteReadThrottlerSleepMicroseconds) \
    M(RemoteWriteThrottlerBytes) \
    M(RemoteWriteThrottlerSleepMicroseconds) \
    M(LocalReadThrottlerBytes) \
    M(LocalReadThrottlerSleepMicroseconds) \
    M(LocalWriteThrottlerBytes) \
    M(LocalWriteThrottlerSleepMicroseconds) \
    M(ThrottlerSleepMicroseconds) \
\
    M(SlowRead) \
    M(ReadBackoff) \
\
    M(ContextLock) \
    M(ContextLockWaitMicroseconds) \
\
    M(RWLockAcquiredReadLocks) \
    M(RWLockAcquiredWriteLocks) \
    M(RWLockReadersWaitMilliseconds) \
    M(RWLockWritersWaitMilliseconds) \
    M(DNSError) \
    M(DNSRequests) \
    M(DNSRequestMicroseconds) \
    M(DNSRequestError) \
    M(DNSReverseRequests) \
    M(DNSReverseRequestMicroseconds) \
    M(DNSReverseError) \
\
    M(TLSHandshakes) \
    M(TLSHandshakeMicroseconds) \
    M(TLSHandshakeErrors) \
    M(TLSServerHandshakes) \
    M(TLSServerHandshakeMicroseconds) \
    M(TLSServerHandshakeErrors) \
    M(TLSServerHandshakesTLSv1) \
    M(TLSServerHandshakesTLSv1_1) \
    M(TLSServerHandshakesTLSv1_2) \
    M(TLSServerHandshakesTLSv1_3) \
    M(TLSServerHandshakesOtherVersion) \
\
    M(RealTimeMicroseconds) \
    M(UserTimeMicroseconds) \
    M(SystemTimeMicroseconds) \
    M(MemoryOvercommitWaitTimeMicroseconds) \
    M(MemoryAllocatorPurge) \
    M(MemoryAllocatorPurgeTimeMicroseconds) \
    M(SoftPageFaults) \
    M(HardPageFaults) \
\
    M(OSIOWaitMicroseconds) \
    M(OSCPUWaitMicroseconds) \
    M(OSCPUVirtualTimeMicroseconds) \
    M(OSReadBytes) \
    M(OSWriteBytes) \
    M(OSReadChars) \
    M(OSWriteChars) \
\
    M(PerfCPUCycles) \
    M(PerfInstructions) \
    M(PerfCacheReferences) \
    M(PerfCacheMisses) \
    M(PerfBranchInstructions) \
    M(PerfBranchMisses) \
    M(PerfBusCycles) \
    M(PerfStalledCyclesFrontend) \
    M(PerfStalledCyclesBackend) \
    M(PerfRefCPUCycles) \
\
    M(PerfCPUClock) \
    M(PerfTaskClock) \
    M(PerfContextSwitches) \
    M(PerfCPUMigrations) \
    M(PerfAlignmentFaults) \
    M(PerfEmulationFaults) \
    M(PerfMinEnabledTime) \
    M(PerfMinEnabledRunningTime) \
    M(PerfDataTLBReferences) \
    M(PerfDataTLBMisses) \
    M(PerfInstructionTLBReferences) \
    M(PerfInstructionTLBMisses) \
    M(PerfLocalMemoryReferences) \
    M(PerfLocalMemoryMisses) \
\
    M(CannotWriteToWriteBufferDiscard) \
\
    M(S3ReadMicroseconds) \
    M(S3ReadRequestsCount) \
    M(S3ReadRequestsErrors) \
    M(S3ReadRequestsThrottling) \
    M(S3ReadRequestsRedirects) \
\
    M(S3WriteMicroseconds) \
    M(S3WriteRequestsCount) \
    M(S3WriteRequestsErrors) \
    M(S3WriteRequestsThrottling) \
    M(S3WriteRequestsRedirects) \
\
    M(DiskS3ReadMicroseconds) \
    M(DiskS3ReadRequestsCount) \
    M(DiskS3ReadRequestsErrors) \
    M(DiskS3ReadRequestsThrottling) \
    M(DiskS3ReadRequestsRedirects) \
\
    M(DiskS3WriteMicroseconds) \
    M(DiskS3WriteRequestsCount) \
    M(DiskS3WriteRequestsErrors) \
    M(DiskS3WriteRequestsThrottling) \
    M(DiskS3WriteRequestsRedirects) \
\
    M(S3DeleteObjects) \
    M(S3CopyObject) \
    M(S3ListObjects) \
    M(S3HeadObject) \
    M(S3GetObjectTagging) \
    M(S3CreateMultipartUpload) \
    M(S3UploadPartCopy) \
    M(S3UploadPart) \
    M(S3AbortMultipartUpload) \
    M(S3CompleteMultipartUpload) \
    M(S3PutObject) \
    M(S3GetObject) \
\
    M(AzureUpload) \
    M(DiskAzureUpload) \
    M(AzureStageBlock) \
    M(DiskAzureStageBlock) \
    M(AzureCommitBlockList) \
    M(DiskAzureCommitBlockList) \
    M(AzureCopyObject) \
    M(DiskAzureCopyObject) \
    M(AzureDeleteObjects) \
    M(DiskAzureDeleteObjects) \
    M(AzureListObjects) \
    M(DiskAzureListObjects) \
\
    M(DiskS3DeleteObjects) \
    M(DiskS3CopyObject) \
    M(DiskS3ListObjects) \
    M(DiskS3HeadObject) \
    M(DiskS3GetObjectTagging) \
    M(DiskS3CreateMultipartUpload) \
    M(DiskS3UploadPartCopy) \
    M(DiskS3UploadPart) \
    M(DiskS3AbortMultipartUpload) \
    M(DiskS3CompleteMultipartUpload) \
    M(DiskS3PutObject) \
    M(DiskS3GetObject) \
\
    M(S3Clients) \
    M(TinyS3Clients) \
\
    M(ReadBufferFromS3Microseconds) \
    M(ReadBufferFromS3InitMicroseconds) \
    M(ReadBufferFromS3Bytes) \
    M(ReadBufferFromS3RequestsErrors) \
\
    M(WriteBufferFromS3Microseconds) \
    M(WriteBufferFromS3Bytes) \
    M(WriteBufferFromS3RequestsErrors) \
    M(WriteBufferFromS3WaitInflightLimitMicroseconds) \
    M(RemoteFSSeeks) \
    M(RemoteFSPrefetches) \
    M(RemoteFSCancelledPrefetches) \
    M(RemoteFSUnusedPrefetches) \
    M(RemoteFSPrefetchedReads) \
    M(RemoteFSPrefetchedBytes) \
    M(RemoteFSUnprefetchedReads) \
    M(RemoteFSUnprefetchedBytes) \
    M(RemoteFSLazySeeks) \
    M(RemoteFSSeeksWithReset) \
    M(RemoteFSBuffers) \
\
    M(ThreadpoolReaderTaskMicroseconds) \
    M(ThreadpoolReaderPrepareMicroseconds) \
    M(ThreadpoolReaderReadBytes) \
    M(ThreadpoolReaderSubmit) \
    M(ThreadpoolReaderSubmitReadSynchronously) \
    M(ThreadpoolReaderSubmitReadSynchronouslyBytes) \
    M(ThreadpoolReaderSubmitReadSynchronouslyMicroseconds) \
    M(ThreadpoolReaderSubmitLookupInCacheMicroseconds) \
    M(AsynchronousReaderIgnoredBytes) \
\
    M(ReadBufferSeekCancelConnection) \
\
    M(SleepFunctionCalls) \
    M(SleepFunctionMicroseconds) \
    M(SleepFunctionElapsedMicroseconds) \
\
    M(ThreadPoolReaderPageCacheHit) \
    M(ThreadPoolReaderPageCacheHitBytes) \
    M(ThreadPoolReaderPageCacheHitElapsedMicroseconds) \
    M(ThreadPoolReaderPageCacheMiss) \
    M(ThreadPoolReaderPageCacheMissBytes) \
    M(ThreadPoolReaderPageCacheMissElapsedMicroseconds) \
\
    M(AsynchronousReadWaitMicroseconds) \
    M(SynchronousReadWaitMicroseconds) \
    M(AsynchronousRemoteReadWaitMicroseconds) \
    M(SynchronousRemoteReadWaitMicroseconds) \
\
\
    M(MainConfigLoads) \
\
    M(KeeperPacketsSent) \
    M(KeeperPacketsReceived) \
    M(KeeperRequestTotal) \
    M(KeeperRequestTotalWithSubrequests) \
    M(KeeperLatency) \
    M(KeeperTotalElapsedMicroseconds) \
    M(KeeperProcessElapsedMicroseconds) \
    M(KeeperPreprocessElapsedMicroseconds) \
    M(KeeperStorageLockWaitMicroseconds) \
    M(KeeperStorageSharedLockWaitMicroseconds) \
    M(KeeperChangelogLockWaitMicroseconds) \
    M(KeeperServerWriteLockWaitMicroseconds) \
    M(KeeperProcessAndResponsesLockWaitMicroseconds) \
    M(KeeperLogStoreAppend) \
    M(KeeperLogStoreAppendMicroseconds) \
    M(KeeperSnapshotWriteMicroseconds) \
    M(KeeperSnapshotApplyMicroseconds) \
    M(KeeperBatchMaxCount) \
    M(KeeperBatchMaxTotalSize) \
    M(KeeperBatchMaxReadCount) \
    M(KeeperBatchMaxReadTotalSize) \
    M(KeeperReadBatchCount) \
    M(KeeperReadBatchTotalRequests) \
    M(KeeperWriteBatchCount) \
    M(KeeperWriteBatchTotalRequests) \
    M(KeeperCommits) \
    M(KeeperCommitsFailed) \
    M(KeeperSnapshotCreations) \
    M(KeeperSnapshotCreationsFailed) \
    M(KeeperSnapshotApplys) \
    M(KeeperSnapshotApplysFailed) \
    M(KeeperReadSnapshot) \
    M(KeeperReadSnapshotObject) \
    M(KeeperReadSnapshotFailed) \
    M(KeeperReadSnapshotDeferred) \
    M(KeeperReadSnapshotStreamingSeeks) \
    M(KeeperSaveSnapshotObject) \
    M(KeeperSaveSnapshotFailed) \
    M(KeeperSaveSnapshot) \
    M(KeeperCreateRequest) \
    M(KeeperRemoveRequest) \
    M(KeeperSetRequest) \
    M(KeeperIncrementRequest) \
    M(KeeperReconfigRequest) \
    M(KeeperCheckRequest) \
    M(KeeperMultiRequest) \
    M(KeeperMultiReadRequest) \
    M(KeeperGetRequest) \
    M(KeeperListRequest) \
    M(KeeperExistsRequest) \
    M(KeeperSetWatchesRequest) \
    M(KeeperCheckWatchRequest) \
    M(KeeperAddWatchRequest) \
    M(KeeperRemoveWatchRequest) \
    M(KeeperWatchesTriggered) \
    M(KeeperWatchTriggeredNodeCreated) \
    M(KeeperWatchTriggeredNodeDeleted) \
    M(KeeperWatchTriggeredNodeDataChanged) \
    M(KeeperWatchTriggeredNodeChildrenChanged) \
    M(KeeperRejectedCommittedLogRollback) \
    M(KeeperChangelogWrittenBytes) \
    M(KeeperChangelogFileSyncMicroseconds) \
    M(KeeperChangelogCompactions) \
    M(KeeperChangelogCompactMicroseconds) \
    M(KeeperChangelogStartupReadMicroseconds) \
    M(KeeperChangelogStartupStitchMicroseconds) \
    M(KeeperChangelogStartupReadEntries) \
    M(KeeperChangelogStartupReadBytes) \
    M(KeeperChangelogZeroFillBytes) \
    M(KeeperChangelogZeroFillMicroseconds) \
    M(KeeperChangelogPrefilledFiles) \
    M(KeeperChangelogPrefilledFileNotReady) \
    M(KeeperChangelogZeroTailTruncations) \
    M(KeeperSnapshotWrittenBytes) \
    M(KeeperSnapshotFileSyncMicroseconds) \
    M(KeeperSnapshotRemoteLoaderErrors) \
\
    M(KeeperLSMTFlushes) \
    M(KeeperLSMTMerges) \
    M(KeeperLSMTFlushExceptions) \
    M(KeeperLSMTMergeExceptions) \
    M(KeeperLSMTFileDeletionExceptions) \
    M(KeeperLSMTFlushWrittenCompressedBytes) \
    M(KeeperLSMTFlushWrittenUncompressedBytes) \
    M(KeeperLSMTMergeWrittenFiles) \
    M(KeeperLSMTMergeWrittenCompressedBytes) \
    M(KeeperLSMTMergeWrittenUncompressedBytes) \
    M(KeeperLSMTMergeConsumedFiles) \
    M(KeeperLSMTMergeConsumedUncompressedBytes) \
    M(KeeperLSMTUncommittedCreates) \
    M(KeeperLSMTUncommittedCreateBytes) \
    M(KeeperLSMTUncommittedUpdates) \
    M(KeeperLSMTUncommittedUpdateBytes) \
    M(KeeperLSMTUncommittedRemoves) \
    M(KeeperLSMTUncommittedRemoveBytes) \
    M(KeeperLSMTCommittedEntryBytes) \
    M(KeeperLSMTThrottledWrites) \
    M(KeeperLSMTCommittedMemtablesCreated) \
    M(KeeperLSMTUncommittedMemtablesCreated) \
    M(KeeperLSMTGetUncommittedNodeHits) \
    M(KeeperLSMTGetUncommittedNodeMisses) \
    M(KeeperLSMTGetCommittedNodeFromMemory) \
    M(KeeperLSMTGetCommittedNodeNonexistent) \
    M(KeeperLSMTGetCommittedNodeLoadedBlock) \
    M(KeeperLSMTNodeCacheEntriesUpdated) \
    M(KeeperLSMTListNamesFromMemtables) \
    M(KeeperLSMTListNamesFromFiles) \
    M(KeeperLSMTListScannedBlocks) \
    M(KeeperLSMTListScannedEntries) \
    M(KeeperLSMTListFilterSkipped) \
    M(KeeperLSMTListFilterFalsePositives) \
    M(KeeperLSMTListFilterTruePositives) \
    M(KeeperLSMTGetBlockFromWeakPtr) \
    M(KeeperLSMTGetBlockFromCache) \
    M(KeeperLSMTGetBlockLoadedGroup) \
    M(KeeperLSMTLoadedBlocks) \
    M(KeeperLSMTLoadedUncompressedBytes) \
\
    M(IOUringSQEsSubmitted) \
    M(IOUringSQEsResubmitsAsync) \
    M(IOUringSQEsResubmitsSync) \
    M(IOUringCQEsCompleted) \
    M(IOUringCQEsFailed) \
\
    M(LogTest) \
    M(LogTrace) \
    M(LogDebug) \
    M(LogInfo) \
    M(LogWarning) \
    M(LogError) \
    M(LogFatal) \
    M(LoggerElapsedNanoseconds) \
\
    M(InterfaceHTTPSendBytes) \
    M(InterfaceHTTPReceiveBytes) \
    M(InterfaceNativeSendBytes) \
    M(InterfaceNativeReceiveBytes) \
    M(InterfacePrometheusSendBytes) \
    M(InterfacePrometheusReceiveBytes) \
    M(InterfaceInterserverSendBytes) \
    M(InterfaceInterserverReceiveBytes) \
    M(InterfaceMySQLSendBytes) \
    M(InterfaceMySQLReceiveBytes) \
    M(InterfacePostgreSQLSendBytes) \
    M(InterfacePostgreSQLReceiveBytes) \
\
    M(KeeperLogsEntryReadFromLatestCache) \
    M(KeeperLogsEntryReadFromFile) \
    M(KeeperLogsReadAheadFillReopens) \
    M(KeeperLogsReadAheadFillDecodedEntries) \
    M(KeeperLogsReadAheadCursorsInstalled) \
    M(KeeperLogsReadAheadPlanEpochMismatches) \
    M(KeeperLogsReadAheadScheduleRejected) \
    M(KeeperLogsReadAheadReadersCreated) \
    M(KeeperLogsReadAheadTimeoutFallbacks) \
    M(KeeperLogsEntryReadFromCommitReadAhead) \
\
    M(JemallocFailedAllocationSampleTracking) \
    M(JemallocFailedDeallocationSampleTracking) \
\
    M(KeeperRequestRejectedDueToSoftMemoryLimitCount) \
    M(KeeperStaleRequestsSkipped) \

namespace ProfileEvents
{
#define M(NAME) extern const Event NAME;
    APPLY_FOR_KEEPER_PROFILE_EVENTS(M)
#undef M

#define M(NAME) NAME,
[[clang::no_destroy]] extern const std::vector<Event> keeper_profile_events
{
    APPLY_FOR_KEEPER_PROFILE_EVENTS(M)
};
#undef M
}

/// Metrics which are useful for Keeper.
/// New metrics should be added manually.
#define APPLY_FOR_KEEPER_METRICS(M) \
    M(BackgroundCommonPoolTask) \
    M(BackgroundCommonPoolSize) \
    M(TCPConnection) \
    M(HTTPConnection) \
    M(OpenFileForRead) \
    M(OpenFileForWrite) \
    M(Read) \
    M(RemoteRead) \
    M(Write) \
    M(NetworkReceive) \
    M(NetworkSend) \
    M(MemoryTracking) \
    M(ContextLockWait) \
    M(Revision) \
    M(VersionInteger) \
    M(RWLockWaitingReaders) \
    M(RWLockWaitingWriters) \
    M(RWLockActiveReaders) \
    M(RWLockActiveWriters) \
    M(GlobalThread) \
    M(GlobalThreadActive) \
    M(GlobalThreadScheduled) \
    M(LocalThread) \
    M(LocalThreadActive) \
    M(LocalThreadScheduled) \
    M(IOPrefetchThreads) \
    M(IOPrefetchThreadsActive) \
    M(IOPrefetchThreadsScheduled) \
    M(IOWriterThreads) \
    M(IOWriterThreadsActive) \
    M(IOWriterThreadsScheduled) \
    M(IOThreads) \
    M(IOThreadsActive) \
    M(IOThreadsScheduled) \
    M(ThreadPoolRemoteFSReaderThreads) \
    M(ThreadPoolRemoteFSReaderThreadsActive) \
    M(ThreadPoolRemoteFSReaderThreadsScheduled) \
    M(ThreadPoolFSReaderThreads) \
    M(ThreadPoolFSReaderThreadsActive) \
    M(ThreadPoolFSReaderThreadsScheduled) \
    M(DiskObjectStorageAsyncThreads) \
    M(DiskObjectStorageAsyncThreadsActive) \
    M(ObjectStorageS3Threads) \
    M(ObjectStorageS3ThreadsActive) \
    M(ObjectStorageS3ThreadsScheduled) \
    M(ObjectStorageAzureThreads) \
    M(ObjectStorageAzureThreadsActive) \
    M(ObjectStorageAzureThreadsScheduled) \
    M(MMappedFiles) \
    M(MMappedFileBytes) \
    M(AsynchronousReadWait) \
    M(S3Requests) \
    M(KeeperAliveConnections) \
    M(KeeperRaftThreadsWaitingForLogsPreprocessing) \
    M(KeeperOutstandingRequests) \
    M(KeeperTTLNodes) \
    M(KeeperChangelogReadAheadThreads) \
    M(KeeperChangelogReadAheadThreadsActive) \
    M(KeeperChangelogReadAheadThreadsScheduled) \
    M(KeeperChangelogStartupReadThreads) \
    M(KeeperChangelogStartupReadThreadsActive) \
    M(KeeperChangelogStartupReadThreadsScheduled) \
    M(KeeperBlockCacheBytes) \
    M(KeeperBlockCacheBlocks) \
    M(KeeperContainerNodes) \
    M(ThreadsInOvercommitTracker) \
    M(IOUringPendingEvents) \
    M(IOUringInFlightEvents) \

namespace CurrentMetrics
{
#define M(NAME) extern const Metric NAME;
    APPLY_FOR_KEEPER_METRICS(M)
#undef M

#define M(NAME) NAME,
[[clang::no_destroy]] extern const std::vector<Metric> keeper_metrics
{
    APPLY_FOR_KEEPER_METRICS(M)
};
#undef M
}

#define APPLY_FOR_KEEPER_HISTOGRAMS(M) \
    M(KeeperResponseTime) \
    M(KeeperReceiveRequestTimeMetricFamily) \
    M(KeeperDispatcherRequestsQueueTimeMetricFamily) \
    M(KeeperWritePreCommitTimeMetricFamily) \
    M(KeeperWriteCommitTimeMetricFamily) \
    M(KeeperDispatcherResponsesQueueTimeMetricFamily) \
    M(KeeperSendResponseTimeMetricFamily) \
    M(KeeperReadWaitForWriteTimeMetricFamily) \
    M(KeeperReadProcessTimeMetricFamily) \
    M(KeeperBatchSizeElementsMetricFamily) \
    M(KeeperBatchSizeBytesMetricFamily) \


namespace HistogramMetrics
{
#define M(NAME) extern MetricFamily &(NAME);
    APPLY_FOR_KEEPER_HISTOGRAMS(M)
#undef M


/// The caller declares this in PrometheusMetricsWriter.cpp. -Wmissing-prototypes requires a declaration here too.
const std::vector<MetricFamily *> & getKeeperHistograms();

const std::vector<MetricFamily *> & getKeeperHistograms()
{
    /// Resolve family references on first use, after static initialization has completed.
    static const std::vector<MetricFamily *> histograms
    {
#define M(NAME) &(NAME),
        APPLY_FOR_KEEPER_HISTOGRAMS(M)
#undef M
    };
    return histograms;
}

}

#undef APPLY_FOR_KEEPER_HISTOGRAMS

namespace DimensionalMetrics
{
    std::vector<MetricFamily *> keeper_dimensional_metrics;
}
