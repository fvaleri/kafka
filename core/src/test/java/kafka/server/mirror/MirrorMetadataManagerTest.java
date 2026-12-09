/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package kafka.server.mirror;

import kafka.server.KafkaConfig;
import kafka.server.ReplicaManager;
import kafka.utils.TestUtils;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.KafkaStorageException;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.message.ReadMirrorStatesResponseData;
import org.apache.kafka.common.message.WriteMirrorStatesResponseData;
import org.apache.kafka.common.metadata.ConfigRecord;
import org.apache.kafka.common.metadata.MirrorTopicStateChangeRecord;
import org.apache.kafka.common.metadata.PartitionRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.protocol.ApiMessage;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.coordinator.mirror.ClusterMirrorBrokerConfig;
import org.apache.kafka.coordinator.mirror.ClusterMirrorConfig;
import org.apache.kafka.coordinator.mirror.ClusterMirrorCoordinator.MirrorStateWrite;
import org.apache.kafka.coordinator.mirror.MetadataManagerBridge;
import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.MetadataProvenance;
import org.apache.kafka.metadata.MetadataCache;
import org.apache.kafka.server.common.NodeToControllerChannelManager;
import org.apache.kafka.server.mirror.MirrorPartition;
import org.apache.kafka.server.mirror.MirrorPartitionMetadata;
import org.apache.kafka.server.mirror.MirrorPartitionState;
import org.apache.kafka.storage.internals.log.UnifiedLog;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import scala.Option;

import static org.apache.kafka.common.internals.Topic.MIRROR_STATE_TOPIC_NAME;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Drives {@link MirrorMetadataManager} against a fake coordinator whose reads and writes are completed by the test,
 * so that races between state writes can be reproduced in a fixed order.
 */
public class MirrorMetadataManagerTest {
    private static final int NODE_ID = 0;
    private static final String MIRROR = "my-mirror";
    private static final String TOPIC = "my-topic";
    private static final Uuid TOPIC_ID = Uuid.randomUuid();
    private static final TopicPartition TP = new TopicPartition(TOPIC, 0);
    private static final long TIMEOUT_MS = 10_000;

    private final FakeCoordinator coordinator = new FakeCoordinator();
    private final ReplicaManager replicaManager = mock(ReplicaManager.class);
    private final MirrorFetcherManager fetcherManager = mock(MirrorFetcherManager.class);
    private final Metrics metrics = new Metrics();
    private final MirrorMetadataCache mirrorCache = new MirrorMetadataCache();
    private MirrorMetadataManager manager;
    private MetadataImage image = MetadataImage.EMPTY;

    @BeforeEach
    public void setUp() throws Exception {
        Properties props = TestUtils.createDummyBrokerConfig();
        props.put(ClusterMirrorBrokerConfig.MIRROR_METADATA_REFRESH_INTERVAL_MS_CONFIG, "3600000");
        props.put(ClusterMirrorBrokerConfig.MIRROR_FAILED_RETRY_INITIAL_BACKOFF_MS_CONFIG, "1");
        props.put(ClusterMirrorBrokerConfig.MIRROR_FAILED_RETRY_MAX_BACKOFF_MS_CONFIG, "1");
        props.put(ClusterMirrorBrokerConfig.MIRROR_FAILED_RETRY_MAX_ATTEMPTS_CONFIG, "10");
        KafkaConfig config = KafkaConfig.fromProps(props);

        when(replicaManager.mirrorFetcherManager()).thenReturn(fetcherManager);
        UnifiedLog log = mock(UnifiedLog.class);
        when(log.latestEpoch()).thenReturn(Optional.of(1));
        when(replicaManager.getLog(TP)).thenReturn(Option.apply(log));

        MetadataCache metadataCache = mock(MetadataCache.class);
        when(metadataCache.getTopicId(TOPIC)).thenReturn(TOPIC_ID);

        manager = new MirrorMetadataManager("dst-cluster", config, mock(NodeToControllerChannelManager.class),
                () -> replicaManager, metadataCache, mirrorCache, metrics, Time.SYSTEM);
    }

    /**
     * Starts the coordinator with the partition in the given steady state (MIRRORING or STOPPED) at stateEpoch 6,
     * matching the desired state of its topic.
     */
    private void startup(MirrorPartitionState state) throws Exception {
        publishInitialImage(state);

        // Startup reconciles the partition, which re-asserts its state (starting the fetchers if MIRRORING)
        manager.onCoordinatorStartup(mp -> NODE_ID, coordinator, coordinator);
        coordinator.nextRead().complete(readResult(state, 5, MirrorPartitionState.UNKNOWN));
        PendingWrite reassert = coordinator.nextWrite();
        assertEquals(state, reassert.write().state());
        reassert.accept(6, (short) 0);
        verify(replicaManager, times(state == MirrorPartitionState.MIRRORING ? 1 : 0))
                .maybeCreateMirrorFetchers(eq(MIRROR), anySet());
        assertTrue(coordinator.writes.isEmpty(), "Unexpected writes: " + coordinator.writes);
    }

    /** Publishes the mirror config and the mirror topic, with the given desired state, led by this broker. */
    private void publishInitialImage(MirrorPartitionState desiredState) {
        // The mirror state topic is led by this broker, so that every coordinator call goes to the fake coordinator
        Uuid stateTopicId = Uuid.randomUuid();
        publish(
                new TopicRecord().setName(MIRROR_STATE_TOPIC_NAME).setTopicId(stateTopicId),
                partitionRecord(stateTopicId),
                new TopicRecord().setName(TOPIC).setTopicId(TOPIC_ID),
                partitionRecord(TOPIC_ID),
                desiredStateRecord(desiredState),
                new ConfigRecord().setResourceType(ConfigResource.Type.CLUSTER_MIRROR.id()).setResourceName(MIRROR)
                        .setName(ClusterMirrorConfig.BOOTSTRAP_SERVERS_CONFIG).setValue("localhost:9092"));
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (manager != null) {
            manager.close();
        }
        metrics.close();
    }

    @Test
    public void testAutomaticRetryRecoversWhenNoStopIsRequested() throws Exception {
        startup(MirrorPartitionState.MIRRORING);

        manager.transitionTo(MIRROR, Set.of(TP), MirrorPartitionState.FAILED, "Fetch failed", false);
        coordinator.nextWrite().accept(7, (short) 1);

        PendingWrite retryWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.MIRRORING, retryWrite.write().state());
        retryWrite.accept(8, (short) 1);

        assertTrue(coordinator.writes.isEmpty(), "Unexpected writes: " + coordinator.writes);
        verify(fetcherManager, never()).removeFetcherForPartitions(any());
        verify(replicaManager, times(2)).maybeCreateMirrorFetchers(eq(MIRROR), anySet());
    }

    @Test
    public void testStopDuringUleRecoveryIsAppliedWhenMirroringIsReached() throws Exception {
        startup(MirrorPartitionState.MIRRORING);
        CompletableFuture<Void> convergence = new CompletableFuture<>();
        when(replicaManager.waitForMirrorReplicaConvergence(TP)).thenReturn(convergence);

        manager.transitionTo(MIRROR, Set.of(TP), MirrorPartitionState.ULE_RECOVERY, null, false);
        PendingWrite uleWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.ULE_RECOVERY, uleWrite.write().state());
        uleWrite.accept(7, (short) 0);

        // There is no transition from ULE_RECOVERY to STOPPING, so the stop is not written yet
        publish(desiredStateRecord(MirrorPartitionState.STOPPED));
        coordinator.nextRead().complete(readResult(MirrorPartitionState.ULE_RECOVERY, 7, MirrorPartitionState.UNKNOWN));
        assertTrue(coordinator.writes.isEmpty(), "Unexpected writes: " + coordinator.writes);

        // Once the replicas converge the partition reaches MIRRORING, which applies the stop
        convergence.complete(null);
        PendingWrite mirroringWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.MIRRORING, mirroringWrite.write().state());
        mirroringWrite.accept(8, (short) 0);
        PendingWrite stopWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.STOPPING, stopWrite.write().state());
        assertEquals(8, stopWrite.write().stateEpoch());
        verify(replicaManager, times(1)).maybeCreateMirrorFetchers(eq(MIRROR), anySet());
    }

    @Test
    public void testUleRecoveryWithoutLogFailsThePartitionPermanently() throws Exception {
        startup(MirrorPartitionState.MIRRORING);
        when(replicaManager.waitForMirrorReplicaConvergence(TP))
                .thenReturn(CompletableFuture.failedFuture(new KafkaStorageException("Log is not available")));

        manager.transitionTo(MIRROR, Set.of(TP), MirrorPartitionState.ULE_RECOVERY, null, false);
        coordinator.nextWrite().accept(7, (short) 0);

        // A missing log is not resolved by retrying, so the failure is non-retryable
        PendingWrite failedWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.FAILED, failedWrite.write().state());
        assertEquals("Log is not available", failedWrite.write().errorMessage());
        assertEquals(7, failedWrite.write().stateEpoch());
        assertTrue(failedWrite.write().nonRetryable());
    }

    @Test
    public void testUleRecoveryFailureFailsThePartitionWithRetry() throws Exception {
        startup(MirrorPartitionState.MIRRORING);
        when(replicaManager.waitForMirrorReplicaConvergence(TP))
                .thenReturn(CompletableFuture.failedFuture(new NotLeaderOrFollowerException("Leadership moved")));

        manager.transitionTo(MIRROR, Set.of(TP), MirrorPartitionState.ULE_RECOVERY, null, false);
        coordinator.nextWrite().accept(7, (short) 0);

        // Other failures are retryable, so that the automatic retry runs the recovery again
        PendingWrite failedWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.FAILED, failedWrite.write().state());
        assertEquals("Leadership moved", failedWrite.write().errorMessage());
        assertFalse(failedWrite.write().nonRetryable());
    }

    @Test
    public void testRecoveredPartitionIsInstalledInCache() throws Exception {
        startup(MirrorPartitionState.MIRRORING);
        // A non-retryable failure, so that no automatic retry runs
        manager.transitionTo(MIRROR, Set.of(TP), MirrorPartitionState.FAILED, "Fatal", true);
        coordinator.nextWrite().accept(7, MirrorPartitionMetadata.NON_RETRYABLE_ERROR);

        CompletableFuture<Void> recovery = manager.recoverFailedPartitions(MIRROR, Set.of(TOPIC));
        coordinator.nextRead().complete(readResult(MirrorPartitionState.FAILED, 7, MirrorPartitionState.MIRRORING));
        PendingWrite recoveryWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.MIRRORING, recoveryWrite.write().state());
        assertEquals(7, recoveryWrite.write().stateEpoch());
        recoveryWrite.accept(8, (short) 0);
        recovery.get(TIMEOUT_MS, TimeUnit.MILLISECONDS);

        // The accepted write is installed in the cache, without running the state action
        MirrorPartitionMetadata cached = mirrorCache.getMetadata(new MirrorPartition(MIRROR, TOPIC_ID, 0));
        assertEquals(MirrorPartitionState.MIRRORING, cached.state());
        assertEquals(8, cached.stateEpoch());
        assertEquals((short) 0, cached.retryAttempt());
        assertTrue(coordinator.writes.isEmpty(), "Unexpected writes: " + coordinator.writes);
        verify(replicaManager, times(1)).maybeCreateMirrorFetchers(eq(MIRROR), anySet());
    }

    @Test
    public void testAcceptedWriteIsComputedWithTheCoordinatorRetryCount() throws Exception {
        startup(MirrorPartitionState.MIRRORING);

        manager.transitionTo(MIRROR, Set.of(TP), MirrorPartitionState.FAILED, "Fetch failed", false);
        coordinator.nextWrite().accept(7, (short) 5);

        // The metadata is computed from the write and the cached metadata, with the retry count of the coordinator,
        // which caps it with its own config
        MirrorPartitionMetadata cached = mirrorCache.getMetadata(new MirrorPartition(MIRROR, TOPIC_ID, 0));
        assertEquals(MirrorPartitionState.FAILED, cached.state());
        assertEquals(7, cached.stateEpoch());
        assertEquals(MirrorPartitionState.MIRRORING, cached.previousState());
        assertEquals(Optional.of("Fetch failed"), cached.errorMessage());
        assertEquals((short) 5, cached.retryAttempt());
    }

    @Test
    public void testAcceptedWriteWithUnexpectedStateEpochReadsThePartition() throws Exception {
        startup(MirrorPartitionState.MIRRORING);

        // The write is based on state epoch 6, but accepted at state epoch 9, so its metadata cannot be computed
        manager.transitionTo(MIRROR, Set.of(TP), MirrorPartitionState.FAILED, "Fetch failed", false);
        coordinator.nextWrite().accept(9, (short) 1);
        assertEquals(6, mirrorCache.getMetadata(new MirrorPartition(MIRROR, TOPIC_ID, 0)).stateEpoch());

        // The partition is read, and the action runs since it is still in the accepted state
        coordinator.nextRead().complete(readResult(MirrorPartitionState.FAILED, 9, MirrorPartitionState.MIRRORING));
        PendingWrite retryWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.MIRRORING, retryWrite.write().state());
        assertEquals(9, retryWrite.write().stateEpoch());
    }

    @Test
    public void testStopWithoutLogFailsThePartitionPermanently() throws Exception {
        startup(MirrorPartitionState.MIRRORING);
        when(replicaManager.getLog(TP)).thenReturn(Option.empty());

        publish(desiredStateRecord(MirrorPartitionState.STOPPED));
        coordinator.nextRead().complete(readResult(MirrorPartitionState.MIRRORING, 6, MirrorPartitionState.UNKNOWN));
        coordinator.nextWrite().accept(7, (short) 0);

        // The partition fails before the last mirror epoch is written, and a missing log is not resolved by retrying
        PendingWrite failedWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.FAILED, failedWrite.write().state());
        assertEquals("Log of partition " + TP + " is not available", failedWrite.write().errorMessage());
        assertEquals(7, failedWrite.write().stateEpoch());
        assertTrue(failedWrite.write().nonRetryable());
        verify(fetcherManager, times(1)).removeFetcherForPartitions(any());
    }

    @Test
    public void testStopCoordinatorStorageErrorFailsThePartitionWithRetry() throws Exception {
        startup(MirrorPartitionState.MIRRORING);

        publish(desiredStateRecord(MirrorPartitionState.STOPPED));
        coordinator.nextRead().complete(readResult(MirrorPartitionState.MIRRORING, 6, MirrorPartitionState.UNKNOWN));
        coordinator.nextWrite().accept(7, (short) 0);

        // The coordinator fails the last mirror epoch write with a storage error, while the partition log is available
        PendingWrite lastMirrorWrite = coordinator.nextWrite();
        assertNull(lastMirrorWrite.write().state());
        lastMirrorWrite.reject(Errors.KAFKA_STORAGE_ERROR);

        // The failure is retryable, so that the automatic retry resumes the stop
        PendingWrite failedWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.FAILED, failedWrite.write().state());
        assertFalse(failedWrite.write().nonRetryable());
    }

    @Test
    public void testFailedWriteErrorIsRetried() throws Exception {
        startup(MirrorPartitionState.MIRRORING);

        manager.transitionTo(MIRROR, Set.of(TP), MirrorPartitionState.FAILED, "Fetch failed", false);
        coordinator.nextWrite().reject(Errors.NOT_COORDINATOR);

        // There is nothing to fall back to, so the FAILED write is sent again after a refresh
        coordinator.nextRead().complete(readResult(MirrorPartitionState.MIRRORING, 6, MirrorPartitionState.UNKNOWN));
        PendingWrite retryWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.FAILED, retryWrite.write().state());
        assertEquals("Fetch failed", retryWrite.write().errorMessage());
        assertEquals(6, retryWrite.write().stateEpoch());
        retryWrite.accept(7, (short) 1);

        // The FAILED action schedules the automatic recovery
        assertEquals(MirrorPartitionState.MIRRORING, coordinator.nextWrite().write().state());
    }

    @Test
    public void testStartFromUnknownWriteErrorIsRetried() throws Exception {
        publishInitialImage(MirrorPartitionState.MIRRORING);
        manager.onCoordinatorStartup(mp -> 0, coordinator, coordinator);
        coordinator.nextRead().complete(readResult(MirrorPartitionState.UNKNOWN, 0, MirrorPartitionState.UNKNOWN));
        PendingWrite startWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.LOG_ALIGNMENT, startWrite.write().state());
        startWrite.reject(Errors.NOT_COORDINATOR);

        // UNKNOWN cannot enter FAILED, so the start is sent again after a refresh instead
        coordinator.nextRead().complete(readResult(MirrorPartitionState.UNKNOWN, 0, MirrorPartitionState.UNKNOWN));
        PendingWrite retryWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.LOG_ALIGNMENT, retryWrite.write().state());
        assertEquals(0, retryWrite.write().stateEpoch());
    }

    @Test
    public void testResumeFailedByWriteErrorIsAppliedWhenPausedIsRestored() throws Exception {
        startup(MirrorPartitionState.MIRRORING);

        // Pause the partition: PAUSING removes the fetchers and writes PAUSED
        publish(desiredStateRecord(MirrorPartitionState.PAUSED));
        coordinator.nextRead().complete(readResult(MirrorPartitionState.MIRRORING, 6, MirrorPartitionState.UNKNOWN));
        coordinator.nextWrite().accept(7, (short) 0);
        PendingWrite pausedWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.PAUSED, pausedWrite.write().state());
        pausedWrite.accept(8, (short) 0);

        // The resume write fails with a non-fencing error, which fails the partition with a retryable error
        publish(desiredStateRecord(MirrorPartitionState.MIRRORING));
        coordinator.nextRead().complete(readResult(MirrorPartitionState.PAUSED, 8, MirrorPartitionState.UNKNOWN));
        PendingWrite resumeWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.MIRRORING, resumeWrite.write().state());
        resumeWrite.reject(Errors.NOT_COORDINATOR);
        PendingWrite failedWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.FAILED, failedWrite.write().state());
        failedWrite.accept(9, (short) 1);

        // There is no transition from FAILED to MIRRORING here, so the automatic retry recovers to PAUSED
        PendingWrite retryWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.PAUSED, retryWrite.write().state());
        retryWrite.accept(10, (short) 1);

        // Entering PAUSED applies the resume that the failure dropped
        PendingWrite resumedWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.MIRRORING, resumedWrite.write().state());
        assertEquals(10, resumedWrite.write().stateEpoch());

        // Entering MIRRORING starts the fetchers again
        resumedWrite.accept(11, (short) 0);
        verify(replicaManager, times(2)).maybeCreateMirrorFetchers(eq(MIRROR), anySet());
    }

    @Test
    public void testStartFailedByWriteErrorIsAppliedWhenStoppedIsRestored() throws Exception {
        startup(MirrorPartitionState.STOPPED);

        // The start write fails with a non-fencing error, which fails the partition with a retryable error
        publish(desiredStateRecord(MirrorPartitionState.MIRRORING));
        coordinator.nextRead().complete(readResult(MirrorPartitionState.STOPPED, 6, MirrorPartitionState.UNKNOWN));
        PendingWrite startWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.LOG_ALIGNMENT, startWrite.write().state());
        startWrite.reject(Errors.NOT_COORDINATOR);
        PendingWrite failedWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.FAILED, failedWrite.write().state());
        failedWrite.accept(7, (short) 1);

        // There is no transition from FAILED to LOG_ALIGNMENT here, so the automatic retry recovers to STOPPED
        PendingWrite retryWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.STOPPED, retryWrite.write().state());
        retryWrite.accept(8, (short) 1);

        // Entering STOPPED applies the start that the failure dropped
        PendingWrite restartWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.LOG_ALIGNMENT, restartWrite.write().state());
        assertEquals(8, restartWrite.write().stateEpoch());
    }

    @Test
    public void testStopFencedByFailureIsAppliedByAutomaticRetry() throws Exception {
        startup(MirrorPartitionState.MIRRORING);

        // The fetcher fails while MIRRORING
        manager.transitionTo(MIRROR, Set.of(TP), MirrorPartitionState.FAILED, "Fetch failed", false);
        PendingWrite failedWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.FAILED, failedWrite.write().state());
        assertEquals(6, failedWrite.write().stateEpoch());

        // The stop is reconciled before FAILED is accepted, so it is written from MIRRORING at the same epoch
        publish(desiredStateRecord(MirrorPartitionState.STOPPED));
        coordinator.nextRead().complete(readResult(MirrorPartitionState.MIRRORING, 6, MirrorPartitionState.UNKNOWN));
        PendingWrite stopWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.STOPPING, stopWrite.write().state());
        assertEquals(6, stopWrite.write().stateEpoch());

        // The coordinator fences STOPPING, whose refresh read is held, and accepts FAILED, which schedules a retry
        stopWrite.reject(Errors.FENCED_STATE_EPOCH);
        CompletableFuture<ReadMirrorStatesResponseData> refreshRead = coordinator.nextRead();
        failedWrite.accept(7, (short) 1);

        // The automatic retry honors the desired state, instead of recovering to MIRRORING
        PendingWrite retryWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.STOPPING, retryWrite.write().state());
        assertEquals(7, retryWrite.write().stateEpoch());
        retryWrite.accept(8, (short) 0);

        // The STOPPING action runs, starting with the last mirror epoch write, which is left pending
        PendingWrite lastMirrorWrite = coordinator.nextWrite();
        assertNull(lastMirrorWrite.write().state());
        assertNotNull(lastMirrorWrite.write().lastMirror());

        // The late refresh finds STOPPING already applied, so the fenced write is not sent again
        refreshRead.complete(readResult(MirrorPartitionState.STOPPING, 8, MirrorPartitionState.UNKNOWN));
        assertTrue(coordinator.writes.isEmpty(), "Unexpected writes: " + coordinator.writes);
        verify(fetcherManager, times(1)).removeFetcherForPartitions(any());
        verify(replicaManager, times(1)).maybeCreateMirrorFetchers(eq(MIRROR), anySet());
    }

    @Test
    public void testPauseFencedByFailureIsAppliedWhenMirroringResumes() throws Exception {
        startup(MirrorPartitionState.MIRRORING);

        // The fetcher fails while MIRRORING
        manager.transitionTo(MIRROR, Set.of(TP), MirrorPartitionState.FAILED, "Fetch failed", false);
        PendingWrite failedWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.FAILED, failedWrite.write().state());

        // The pause is reconciled before FAILED is accepted, so it is written from MIRRORING at the same epoch
        publish(desiredStateRecord(MirrorPartitionState.PAUSED));
        coordinator.nextRead().complete(readResult(MirrorPartitionState.MIRRORING, 6, MirrorPartitionState.UNKNOWN));
        PendingWrite pauseWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.PAUSING, pauseWrite.write().state());
        assertEquals(6, pauseWrite.write().stateEpoch());

        // The coordinator fences PAUSING, whose refresh read is held, and accepts FAILED, which schedules a retry
        pauseWrite.reject(Errors.FENCED_STATE_EPOCH);
        CompletableFuture<ReadMirrorStatesResponseData> refreshRead = coordinator.nextRead();
        failedWrite.accept(7, (short) 1);

        // There is no transition from FAILED to PAUSING, so the automatic retry recovers to MIRRORING
        PendingWrite retryWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.MIRRORING, retryWrite.write().state());
        assertEquals(7, retryWrite.write().stateEpoch());
        retryWrite.accept(8, (short) 1);

        // Entering MIRRORING applies the pause instead of starting the fetchers
        PendingWrite resumedPauseWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.PAUSING, resumedPauseWrite.write().state());
        assertEquals(8, resumedPauseWrite.write().stateEpoch());
        resumedPauseWrite.accept(9, (short) 0);

        // The PAUSING action removes the fetchers and requests PAUSED, which is left pending
        PendingWrite pausedWrite = coordinator.nextWrite();
        assertEquals(MirrorPartitionState.PAUSED, pausedWrite.write().state());

        // The late refresh finds PAUSING already applied, so the fenced write is not sent again
        refreshRead.complete(readResult(MirrorPartitionState.PAUSING, 9, MirrorPartitionState.UNKNOWN));
        assertTrue(coordinator.writes.isEmpty(), "Unexpected writes: " + coordinator.writes);
        verify(fetcherManager, times(1)).removeFetcherForPartitions(any());
        verify(replicaManager, times(1)).maybeCreateMirrorFetchers(eq(MIRROR), anySet());
    }

    private void publish(ApiMessage... records) {
        MetadataDelta delta = new MetadataDelta(image);
        for (ApiMessage record : records) {
            delta.replay(record);
        }
        image = delta.apply(MetadataProvenance.EMPTY);
        manager.onMetadataUpdate(delta, image, null);
    }

    private static PartitionRecord partitionRecord(Uuid topicId) {
        return new PartitionRecord().setTopicId(topicId).setPartitionId(0)
                .setReplicas(List.of(NODE_ID)).setIsr(List.of(NODE_ID))
                .setLeader(NODE_ID).setLeaderEpoch(1).setPartitionEpoch(0);
    }

    private static MirrorTopicStateChangeRecord desiredStateRecord(MirrorPartitionState state) {
        return new MirrorTopicStateChangeRecord().setTopicName(TOPIC).setMirrorName(MIRROR).setDesiredState(state.value());
    }

    private static ReadMirrorStatesResponseData readResult(MirrorPartitionState state, int stateEpoch,
                                                           MirrorPartitionState previousState) {
        ReadMirrorStatesResponseData data = new ReadMirrorStatesResponseData();
        ReadMirrorStatesResponseData.TopicResult topicResult = new ReadMirrorStatesResponseData.TopicResult()
                .setTopicName(TOPIC);
        topicResult.partitions().add(new ReadMirrorStatesResponseData.PartitionResult()
                .setPartitionIndex(TP.partition())
                .setState(state.value())
                .setStateEpoch(stateEpoch)
                .setPreviousState(previousState.value()));
        data.topics().add(topicResult);
        return data;
    }

    private record PendingWrite(MirrorStateWrite write, CompletableFuture<WriteMirrorStatesResponseData> future) {
        /** Accepts the write: the coordinator only returns the new state epoch and the retry count. */
        void accept(int stateEpoch, short retryAttempt) {
            complete(new WriteMirrorStatesResponseData.PartitionResult()
                    .setPartitionIndex(write.partition())
                    .setStateEpoch(stateEpoch)
                    .setRetryAttempt(retryAttempt));
        }

        void reject(Errors error) {
            complete(new WriteMirrorStatesResponseData.PartitionResult()
                    .setPartitionIndex(write.partition())
                    .setErrorCode(error.code()));
        }

        private void complete(WriteMirrorStatesResponseData.PartitionResult partitionResult) {
            WriteMirrorStatesResponseData data = new WriteMirrorStatesResponseData();
            WriteMirrorStatesResponseData.TopicResult topicResult = new WriteMirrorStatesResponseData.TopicResult()
                    .setTopicName(TOPIC);
            topicResult.partitions().add(partitionResult);
            data.topics().add(topicResult);
            future.complete(data);
        }
    }

    /** A local coordinator whose reads and writes stay pending until the test completes them. */
    private static class FakeCoordinator implements MetadataManagerBridge.CoordinatorReader,
            MetadataManagerBridge.CoordinatorWriter {
        final BlockingQueue<CompletableFuture<ReadMirrorStatesResponseData>> reads = new LinkedBlockingQueue<>();
        final BlockingQueue<PendingWrite> writes = new LinkedBlockingQueue<>();

        @Override
        public CompletableFuture<ReadMirrorStatesResponseData> readPartitionStates(String mirrorName,
                                                                                   Map<String, Set<Integer>> partitions) {
            CompletableFuture<ReadMirrorStatesResponseData> future = new CompletableFuture<>();
            reads.add(future);
            return future;
        }

        @Override
        public CompletableFuture<Set<String>> readMirrorNames() {
            return CompletableFuture.completedFuture(Set.of());
        }

        @Override
        public CompletableFuture<WriteMirrorStatesResponseData> writePartitionStates(String mirrorName,
                                                                                     Map<String, Set<MirrorStateWrite>> states) {
            assertEquals(Set.of(TOPIC), states.keySet());
            assertEquals(1, states.get(TOPIC).size());
            CompletableFuture<WriteMirrorStatesResponseData> future = new CompletableFuture<>();
            writes.add(new PendingWrite(states.get(TOPIC).iterator().next(), future));
            return future;
        }

        @Override
        public CompletableFuture<Void> writeMirrorTombstones(String mirrorName) {
            return CompletableFuture.completedFuture(null);
        }

        CompletableFuture<ReadMirrorStatesResponseData> nextRead() throws InterruptedException {
            CompletableFuture<ReadMirrorStatesResponseData> read = reads.poll(TIMEOUT_MS, TimeUnit.MILLISECONDS);
            assertNotNull(read, "Timed out waiting for a coordinator read");
            return read;
        }

        PendingWrite nextWrite() throws InterruptedException {
            PendingWrite write = writes.poll(TIMEOUT_MS, TimeUnit.MILLISECONDS);
            assertNotNull(write, "Timed out waiting for a coordinator write");
            return write;
        }
    }
}
