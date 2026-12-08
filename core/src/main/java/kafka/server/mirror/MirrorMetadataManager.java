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
import kafka.server.mirror.MirrorSourceSyncer.SourceTopicMetadata;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ClusterMirrorListing;
import org.apache.kafka.clients.admin.DescribeClusterMirrorsOptions;
import org.apache.kafka.clients.admin.DescribeClusterMirrorsResult;
import org.apache.kafka.clients.admin.ListClusterMirrorsOptions;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.LastMirror;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.KafkaStorageException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.message.DeleteClusterMirrorRequestData;
import org.apache.kafka.common.message.MirrorPidResetRecord;
import org.apache.kafka.common.message.PauseMirrorTopicsRequestData;
import org.apache.kafka.common.message.ResumeMirrorTopicsRequestData;
import org.apache.kafka.common.message.StartMirrorTopicsRequestData;
import org.apache.kafka.common.message.StopMirrorTopicsRequestData;
import org.apache.kafka.common.message.WriteMirrorStatesResponseData;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.record.ControlRecordUtils;
import org.apache.kafka.common.record.DefaultRecordBatch;
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.requests.ProduceResponse;
import org.apache.kafka.common.requests.ReadMirrorOffsetsResponse;
import org.apache.kafka.common.requests.ReadMirrorStatesResponse;
import org.apache.kafka.common.utils.ExponentialBackoff;
import org.apache.kafka.common.utils.LogContext;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.coordinator.mirror.ClusterMirrorBrokerConfig;
import org.apache.kafka.coordinator.mirror.ClusterMirrorConfig;
import org.apache.kafka.coordinator.mirror.ClusterMirrorCoordinator.MirrorStateWrite;
import org.apache.kafka.coordinator.mirror.MetadataManagerBridge;
import org.apache.kafka.image.ConfigurationDelta;
import org.apache.kafka.image.LocalReplicaChanges;
import org.apache.kafka.image.MetadataDelta;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.TopicImage;
import org.apache.kafka.image.loader.LoaderManifest;
import org.apache.kafka.image.publisher.MetadataPublisher;
import org.apache.kafka.metadata.MetadataCache;
import org.apache.kafka.server.common.NodeToControllerChannelManager;
import org.apache.kafka.server.common.RequestLocal;
import org.apache.kafka.server.mirror.MirrorPartition;
import org.apache.kafka.server.mirror.MirrorPartitionFSM;
import org.apache.kafka.server.mirror.MirrorPartitionMetadata;
import org.apache.kafka.server.mirror.MirrorPartitionState;
import org.apache.kafka.server.util.KafkaScheduler;
import org.apache.kafka.server.util.PatternUtils;
import org.apache.kafka.storage.internals.log.AppendOrigin;
import org.apache.kafka.storage.internals.log.UnifiedLog;

import com.google.re2j.Pattern;

import org.slf4j.Logger;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import scala.jdk.javaapi.CollectionConverters;

import static kafka.server.mirror.MirrorMetadataUtils.RETRY_BACKOFF_MS;
import static org.apache.kafka.server.mirror.MirrorPartitionMetadata.NON_RETRYABLE_ERROR;

/**
 * Broker-side driver of mirror partition state.
 * For the mirror partitions this broker leads, it reconciles the desired state from the metadata image with the
 * coordinator state, writes transitions through {@link MirrorCoordinatorSender}, and runs the action of each state
 * once the coordinator accepts it. It also validates and prepares mirror admin requests for {@code KafkaApis} through
 * {@link MirrorRequestValidator}, and starts the source cluster metadata sync through {@link MirrorSourceSyncer}.
 * Leader epoch bumps are delegated to {@link MirrorLeaderEpochBumper}.
 */
@SuppressWarnings({"ClassDataAbstractionCoupling", "ClassFanOutComplexity"})
public final class MirrorMetadataManager implements MetadataManagerBridge, MetadataPublisher, AutoCloseable {
    // Mirror config keys that do not affect source connections (reconnection not needed)
    private static final Set<String> SKIP_RECONNECT_MIRROR_CONFIGS = Set.of(
            ClusterMirrorConfig.TOPICS_INCLUDE_CONFIG, ClusterMirrorConfig.TOPICS_EXCLUDE_CONFIG,
            ClusterMirrorConfig.GROUPS_INCLUDE_CONFIG, ClusterMirrorConfig.GROUPS_EXCLUDE_CONFIG,
            ClusterMirrorConfig.ACLS_INCLUDE_CONFIG, ClusterMirrorConfig.ACLS_EXCLUDE_CONFIG);

    // Topic config keys that trigger mirror partition re-evaluation when changed
    private static final Set<String> WATCHED_TOPIC_CONFIGS = Set.of(
            TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG);

    private final Logger log;
    private final String clusterId;
    private final KafkaConfig brokerConfig;
    private final int nodeId;
    private final String name;

    private final Supplier<ReplicaManager> replicaManagerSupplier;
    private final MetadataCache metadataCache;
    private final MirrorMetadataCache mirrorCache;
    private final KafkaScheduler scheduler;
    private final Time time;

    private final MirrorCoordinatorSender coordSender;
    private final MirrorRequestValidator requestValidator;
    private final MirrorLeaderEpochBumper epochBumper;
    private final MirrorSourceSyncer sourceSyncer;

    private volatile boolean isInitialized = false;
    private volatile MetadataImage metadataImage = MetadataImage.EMPTY;
    private final Map<TopicPartition, PendingTransition> pendingStateTransitions = new ConcurrentHashMap<>();
    private final Set<TopicPartition> pendingRetryResets = ConcurrentHashMap.newKeySet();

    public MirrorMetadataManager(
        String clusterId,
        KafkaConfig brokerConfig,
        NodeToControllerChannelManager controllerClient,
        Supplier<ReplicaManager> replicaManagerSupplier,
        MetadataCache metadataCache,
        MirrorMetadataCache mirrorCache,
        Metrics metrics,
        Time time
    ) {
        this.clusterId = clusterId;
        this.brokerConfig = brokerConfig;
        this.nodeId = brokerConfig.nodeId();
        LogContext logContext = MirrorMetadataUtils.logContext(MirrorMetadataManager.class, nodeId);
        this.name = logContext.logPrefix();
        this.log = logContext.logger(MirrorMetadataManager.class);

        this.replicaManagerSupplier = replicaManagerSupplier;
        this.metadataCache = metadataCache;
        this.mirrorCache = mirrorCache;
        this.scheduler = new KafkaScheduler(1, true, "mirror-manager-");
        this.time = time;

        this.coordSender = new MirrorCoordinatorSender(brokerConfig, () -> metadataImage, mirrorCache, metadataCache, metrics, time);
        this.requestValidator = new MirrorRequestValidator(nodeId, () -> metadataImage, coordSender);
        this.epochBumper = new MirrorLeaderEpochBumper(nodeId, controllerClient, () -> metadataImage, scheduler);
        this.sourceSyncer = new MirrorSourceSyncer(brokerConfig, replicaManagerSupplier, controllerClient,
                mirrorCache, metadataCache, () -> metadataImage, this::transitionTo, this::cleanUpDeletedMirror,
                coordSender::readLocalMirrorNames, epochBumper::maybeBumpLeaderEpochs);
    }

    @Override
    public String name() {
        return name;
    }

    /**
     * Called by the coordinator when startup is invoked.
     * Starts the scheduler and collaborators, then reconciles any mirror leader partitions whose metadata
     * deltas arrived before initialization and were therefore skipped by onMetadataUpdate.
     * This also covers partitions whose coordinator is on another broker.
     */
    @Override
    public void onCoordinatorStartup(Function<MirrorPartition, Integer> coordPartFinder,
                                     MetadataManagerBridge.CoordinatorReader coordinatorReader,
                                     MetadataManagerBridge.CoordinatorWriter coordinatorWriter) {
        log.debug("Coordinator is starting up");
        scheduler.startup();
        coordSender.startup(coordPartFinder, coordinatorReader, coordinatorWriter);
        sourceSyncer.startup();
        this.isInitialized = true;

        Set<TopicPartition> mirrorLeaders = MirrorMetadataUtils.getMirrorPartitionsLedBy(metadataImage, nodeId).keySet();
        if (!mirrorLeaders.isEmpty()) {
            reconcilePartitions(mirrorLeaders);
        }
    }

    /**
     * Called after a coordinator shard finishes loading.
     * Only logs, as reconciliation reads that fail while a shard loads are retried until they succeed,
     * the same way as for shards hosted by other brokers.
     */
    @Override
    public void onShardLoaded(int coordPartIndex) {
        log.debug("Coordinator shard {} loaded", coordPartIndex);
    }

    /**
     * Called when cluster metadata is updated by the KRaft metadata publisher thread.
     * Collects the mirror partitions that need to be reconciled, and handle mirror
     * configuration side effects (connection refresh, tombstones).
     */
    @Override
    public void onMetadataUpdate(MetadataDelta delta, MetadataImage newImage, LoaderManifest manifest) {
        this.metadataImage = newImage;
        if (!isInitialized) {
            return;
        }

        Set<String> configuredMirrors = MirrorMetadataUtils.getConfiguredMirrors(metadataImage);
        Set<TopicPartition> mirrorLeaders = processTopicsDelta(delta, newImage, configuredMirrors);
        mirrorLeaders.addAll(processConfigsDelta(delta, newImage, configuredMirrors));

        if (mirrorLeaders.isEmpty()) {
            return;
        }

        log.info("Cluster metadata updated for partitions {}", mirrorLeaders);
        reconcilePartitions(mirrorLeaders);
        epochBumper.maybeCompletePendingBumps();
    }

    /**
     * Called after a coordinator shard finishes unloading.
     * Only logs, as partition state is cleaned up on leadership changes.
     */
    @Override
    public void onShardUnloaded(int coordPartIndex, int numPartitions) {
        log.debug("Coordinator shard {} unloaded", coordPartIndex);
    }

    /**
     * Called by the MirrorCoordinator when shutdown is invoked.
     * Closes source Admin clients as they may hold pending operations.
     */
    @Override
    public void onCoordinatorShutdown() {
        log.debug("Coordinator is shutting down");
        sourceSyncer.closeAndRemoveSourceAdmins();
    }

    /**
     * Called when broker is shutdown.
     * Closes all resources cleanly.
     */
    @Override
    public void close() throws Exception {
        coordSender.shutdown();
        sourceSyncer.shutdown();
        scheduler.shutdown();
        pendingStateTransitions.clear();
        epochBumper.close();
    }

    private Set<TopicPartition> processTopicsDelta(MetadataDelta delta,
                                                   MetadataImage image,
                                                   Set<String> configuredMirrors) {
        Set<TopicPartition> result = new HashSet<>();
        if (delta.topicsDelta() == null) {
            return result;
        }

        LocalReplicaChanges localReplicaChanges = delta.topicsDelta().localChanges(nodeId);

        // This broker became leader for a mirror partition
        localReplicaChanges.leaders().keySet().forEach(tp -> {
            String mirrorName = image.topics().getTopic(tp.topic()).mirrorName();
            if (mirrorName != null && configuredMirrors.contains(mirrorName)) {
                result.add(tp);
            }
        });

        // Controller wrote a new desired state for a mirror topic
        localReplicaChanges.mirrorTopicStates().keySet().forEach(topicId ->
                addMirrorLeaderPartitions(image.topics().getTopic(topicId), configuredMirrors, result));

        // This broker lost leadership of a mirror partition: drop its in-flight state,
        // and its cached metadata unless this broker also hosts its coordinator
        localReplicaChanges.followers().keySet().forEach(tp -> {
            String mirrorName = image.topics().getTopic(tp.topic()).mirrorName();
            if (mirrorName == null) {
                return;
            }
            pendingStateTransitions.remove(tp);
            epochBumper.removePartitions(Set.of(tp));
            if (!coordSender.isLocalCoordinatorFor(mirrorName, metadataCache.getTopicId(tp.topic()), tp.partition())) {
                MirrorPartition mp = mirrorPartition(mirrorName, tp);
                mirrorCache.removePartitionMetadata(mp);
            }
        });

        return result;
    }

    private Set<TopicPartition> processConfigsDelta(MetadataDelta delta,
                                                    MetadataImage image,
                                                    Set<String> configuredMirrors) {
        Set<TopicPartition> result = new HashSet<>();
        if (delta.configsDelta() == null) {
            return result;
        }

        Set<String> mirrorsToReconnect = new HashSet<>();

        for (var entry : delta.configsDelta().changes().entrySet()) {
            ConfigResource resource = entry.getKey();

            // Mirror config changed or deleted: tear down connections
            if (resource.type() == ConfigResource.Type.CLUSTER_MIRROR) {
                applyMirrorConfigChange(resource, entry.getValue(), delta.image(), image)
                        .ifPresent(mirrorsToReconnect::add);

            // Watched topic config changed
            } else if (resource.type() == ConfigResource.Type.TOPIC
                    && entry.getValue().changes().keySet().stream().anyMatch(WATCHED_TOPIC_CONFIGS::contains)) {
                addMirrorLeaderPartitions(image.topics().getTopic(resource.name()), configuredMirrors, result);
            }
        }

        if (!mirrorsToReconnect.isEmpty()) {
            MirrorMetadataUtils.getMirrorPartitionsLedBy(image, nodeId).forEach((tp, mirrorName) -> {
                if (mirrorsToReconnect.contains(mirrorName)
                        && mirrorCache.getPartitionMetadata(mirrorPartition(mirrorName, tp)).state() == MirrorPartitionState.MIRRORING) {
                    result.add(tp);
                }
            });
        }

        return result;
    }

    private Optional<String> applyMirrorConfigChange(ConfigResource resource,
                                                     ConfigurationDelta configDelta,
                                                     MetadataImage prevImage,
                                                     MetadataImage image) {
        String mirrorName = resource.name();
        boolean mirrorDeleted = image.configs().configProperties(resource).isEmpty();
        if (mirrorDeleted) {
            log.info("Mirror '{}' has been deleted. Writing tombstone records.", mirrorName);
            cleanUpDeletedMirror(mirrorName);
            sourceSyncer.removeMirrorTopicMetrics(mirrorName);
        }

        boolean isNewMirror = prevImage.configs().configProperties(resource).isEmpty();
        boolean needsReconnection = !isNewMirror && configDelta.changes().keySet().stream()
                .anyMatch(key -> !SKIP_RECONNECT_MIRROR_CONFIGS.contains(key));
        if (needsReconnection) {
            log.info("Mirror '{}' has config changes. Recreating connections.", mirrorName);
        }

        if (needsReconnection || mirrorDeleted) {
            mirrorCache.removeSourceClusterLeaders(mirrorName);
            sourceSyncer.closeAndRemoveSourceAdmins(mirrorName);
            MirrorFetcherManager mirrorFetcherManager = replicaManagerSupplier.get().mirrorFetcherManager();
            mirrorFetcherManager.removeFetchersForMirror(mirrorName);
            mirrorFetcherManager.shutdownIdleFetcherThreads();
        }

        return (needsReconnection && !mirrorDeleted) ? Optional.of(mirrorName) : Optional.empty();
    }

    private void addMirrorLeaderPartitions(TopicImage topicImage,
                                           Set<String> configuredMirrors,
                                           Set<TopicPartition> result) {
        if (topicImage == null || topicImage.mirrorName() == null
                || !configuredMirrors.contains(topicImage.mirrorName())) {
            return;
        }
        result.addAll(MirrorMetadataUtils.getPartitionsLedBy(topicImage, nodeId));
    }

    /**
     * Cleans up a deleted mirror.
     * Removes its cache entries, source leaders and pending epoch bumps,
     * and writes tombstones for its locally coordinated partitions.
     */
    private void cleanUpDeletedMirror(String mirrorName) {
        // Collect the mirror's partitions before removing them from the cache,
        // to clear their pending epoch bumps
        Set<TopicPartition> partitions = new HashSet<>();
        mirrorCache.getMirrorPartitions().forEach(mp -> {
            if (mp.mirrorName().equals(mirrorName)) {
                metadataCache.getTopicName(mp.topicId())
                        .ifPresent(topicName -> partitions.add(new TopicPartition(topicName, mp.partition())));
            }
        });

        epochBumper.removePartitions(partitions);
        mirrorCache.removeMirrorPartitions(mirrorName);
        mirrorCache.removeSourceClusterLeaders(mirrorName);

        coordSender.writeMirrorTombstones(mirrorName)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.warn("Failed to write tombstone for mirror {}: {}. Will retry later.",
                                mirrorName, ex.getMessage());
                    }
                });
    }

    /**
     * Reads the coordinator state of the given mirror partitions, batched by mirror, and reconciles each with its
     * desired state. Partitions that could not be read are read again after a backoff, while partitions of topics
     * that are no longer mirror topics, or whose mirror is not configured, are dropped.
     */
    private void reconcilePartitions(Set<TopicPartition> topicPartitions) {
        log.info("Reconciling leader partition(s): {}", topicPartitions);
        // A partition of a mirror without config (e.g. just deleted) must not be reconciled: its writes would recreate
        // the coordinator state removed by the mirror tombstones, and it could not connect to the source cluster
        Set<String> configuredMirrors = MirrorMetadataUtils.getConfiguredMirrors(metadataImage);
        Map<String, Map<String, Set<Integer>>> partitionsByMirror = new HashMap<>();
        topicPartitions.forEach(tp -> {
            TopicImage topicImage = metadataImage.topics().getTopic(tp.topic());
            if (topicImage != null && topicImage.mirrorName() != null
                    && configuredMirrors.contains(topicImage.mirrorName())) {
                partitionsByMirror.computeIfAbsent(topicImage.mirrorName(), k -> new HashMap<>())
                        .computeIfAbsent(tp.topic(), k -> new HashSet<>())
                        .add(tp.partition());
            }
        });
        partitionsByMirror.forEach((mirrorName, partitions) ->
            coordSender.readStates(mirrorName, partitions).thenAccept(data -> {
                // A top-level error means the whole request failed and its partitions have no result.
                // Partitions without a result or with a per-partition error are read again after a backoff.
                if (data.errorCode() != Errors.NONE.code()) {
                    log.warn("Coordinator read failed with top-level error: {}", Errors.forCode(data.errorCode()));
                }
                Set<TopicPartition> partitionsToRetry = new HashSet<>();
                partitions.forEach((topic, parts) -> parts.forEach(part -> {
                    var partitionResult = MirrorMetadataUtils.findPartitionResult(data, topic, part);
                    if (partitionResult == null || partitionResult.errorCode() != Errors.NONE.code()) {
                        partitionsToRetry.add(new TopicPartition(topic, part));
                        return;
                    }
                    MirrorPartitionState desiredState = MirrorMetadataUtils.getDesiredMirrorState(metadataImage, topic);
                    reconcileDesiredState(mirrorName, new TopicPartition(topic, part),
                            MirrorPartitionState.fromValue(partitionResult.state()), desiredState);
                }));
                if (!partitionsToRetry.isEmpty()) {
                    scheduleRetry(mirrorName, () -> reconcilePartitions(partitionsToRetry),
                            RETRY_BACKOFF_MS, "Coordinator read returned no usable state for " + partitionsToRetry);
                }
            }));
    }

    private void reconcileDesiredState(String mirrorName,
                                       TopicPartition tp,
                                       MirrorPartitionState currentState,
                                       MirrorPartitionState desiredState) {
        boolean stopRequested = desiredState == MirrorPartitionState.STOPPED;

        // Tiered storage only matters while mirroring is wanted, so stopped topics may enable it.
        // UNKNOWN cannot transition to FAILED, since there is no state to recover to. Such partitions proceed
        // to LOG_ALIGNMENT, where handleLogAlignment fails them before touching the log or the source
        if (!stopRequested && currentState != MirrorPartitionState.UNKNOWN && failIfTieredStorageEnabled(mirrorName, tp)) {
            return;
        }

        MirrorPartitionMetadata mpm = mirrorCache.getPartitionMetadata(mirrorPartition(mirrorName, tp));
        Optional<MirrorPartitionState> target =
                MirrorPartitionFSM.nextState(mpm.previousState(), currentState, desiredState);
        if (target.isPresent()) {
            transitionTo(mirrorName, tp, target.get());
        } else if (currentState == MirrorPartitionState.FAILED) {
            // The desired state cannot be applied from FAILED with this previous state: keep failing, so that
            // automatic recovery continues and the desired state is applied once the partition allows it
            transitionTo(mirrorName, Set.of(tp), MirrorPartitionState.FAILED,
                    mpm.errorMessage().orElse(null), mpm.retryAttempt() == NON_RETRYABLE_ERROR);
        } else if (currentState != MirrorPartitionState.UNKNOWN) {
            // Already in the desired state, or in a state that applies it once a steady state is reached (see
            // applyDesiredState). Re-assert the current state, so that a new leader resumes its side effects.
            // Repeats on the same leader are suppressed in buildStateWrites
            transitionTo(mirrorName, tp, currentState);
        }
    }

    /**
     * Writes a targetState transition for each partition, routing to either the local or remote
     * coordinator via {@link MirrorCoordinatorSender}. On successful write, dispatches side effects
     * through {@link #runStateAction}.
     */
    public void transitionTo(String mirrorName,
                             Set<TopicPartition> topicPartitions,
                             MirrorPartitionState targetState,
                             String errorMessage,
                             boolean nonRetryable) {
        Map<String, Set<MirrorStateWrite>> writes =
                buildStateWrites(mirrorName, topicPartitions, targetState, errorMessage, nonRetryable);
        if (!writes.isEmpty()) {
            sendStateWrites(mirrorName, writes);
        }
    }

    private Map<String, Set<MirrorStateWrite>> buildStateWrites(String mirrorName,
                                                                Set<TopicPartition> topicPartitions,
                                                                MirrorPartitionState targetState,
                                                                String errorMessage,
                                                                boolean nonRetryable) {
        Map<String, Set<MirrorStateWrite>> writes = new HashMap<>();
        for (TopicPartition tp : topicPartitions) {
            MirrorPartitionMetadata entry = mirrorCache.getPartitionMetadata(mirrorPartition(mirrorName, tp));
            MirrorPartitionState currentState = entry != null ? entry.state() : null;
            PendingTransition pending = pendingStateTransitions.get(tp);
            if (targetState != MirrorPartitionState.MIRRORING && pending != null && pending.suppresses(targetState, entry)) {
                log.debug("Skipping state transition for partition {}. Reason: Already transitioning to {}.",
                        tp, targetState);
                continue;
            }
            pendingStateTransitions.put(tp, new PendingTransition(targetState, entry.stateEpoch()));

            if (targetState == MirrorPartitionState.FAILED) {
                log.info("Transitioning partition {} from {} to {} due to {}{}",
                        tp, currentState, targetState, errorMessage,
                        nonRetryable ? " (non-retryable error)" : " (retryable error)");
            } else {
                log.info("Transitioning partition {} from {} to {}", tp, currentState, targetState);
            }

            MirrorPartition mp = mirrorPartition(mirrorName, tp);
            MirrorStateWrite write = new MirrorStateWrite(tp.partition(), targetState,
                    MirrorMetadataUtils.getLeaderEpoch(metadataImage, tp),
                    mirrorCache.getPartitionMetadata(mp).stateEpoch(),
                    null, errorMessage, (short) -1, nonRetryable);
            writes.computeIfAbsent(tp.topic(), k -> new HashSet<>()).add(write);
        }
        return writes;
    }

    private void sendStateWrites(String mirrorName, Map<String, Set<MirrorStateWrite>> writes) {
        coordSender.writeStates(mirrorName, writes).thenAccept(data -> {
            // A top-level error means the whole request failed (local coordinator exception, remote node unavailable
            // or failing), and the response has no partition results. Partitions without a result, for this or any
            // other reason, are handled as COORDINATOR_NOT_AVAILABLE, whatever the top-level error, so that they are
            // always retried. Per-partition errors come from the shard, and only concern that partition's write.
            if (data.errorCode() != Errors.NONE.code()) {
                log.warn("Coordinator write failed with top-level error {}: {}",
                        Errors.forCode(data.errorCode()), data.errorMessage());
            }
            writes.forEach((topic, topicWrites) -> topicWrites.forEach(write -> {
                TopicPartition tp = new TopicPartition(topic, write.partition());
                var partitionResult = MirrorMetadataUtils.findPartitionResult(data, topic, write.partition());
                Errors error = partitionResult != null
                        ? Errors.forCode(partitionResult.errorCode()) : Errors.COORDINATOR_NOT_AVAILABLE;
                handleWriteResult(mirrorName, tp, write, error, partitionResult);
            }));
        });
    }

    /**
     * Handles the coordinator result of a partition write: applies accepted transitions to the cache and triggers
     * their side effects, and retries, discards, or fails rejected ones depending on the error.
     */
    private void handleWriteResult(String mirrorName, TopicPartition tp, MirrorStateWrite write, Errors error,
                                   WriteMirrorStatesResponseData.PartitionResult result) {
        MirrorPartitionState state = write.state();
        switch (error) {
            case NONE -> applyAcceptedTransition(mirrorName, tp, mirrorPartition(mirrorName, tp), state, result);
            case INVALID_CLUSTER_MIRROR_STATE -> {
                // Stale retry that fires after the partition moved on
                log.warn("Coordinator rejected transition of partition {} to {} as invalid", tp, state);
                clearPendingTransition(tp, state);
            }
            // The cached epochs are still valid while the shard loads, so the write is sent again without a refresh
            case COORDINATOR_LOAD_IN_PROGRESS -> scheduleRetry(tp.toString(),
                    () -> retryStateWrite(mirrorName, tp, write), RETRY_BACKOFF_MS, "Coordinator loading");
            // No result: read the current epochs first, after a backoff, since the coordinator may stay unavailable
            case COORDINATOR_NOT_AVAILABLE -> scheduleRetry(tp.toString(),
                    () -> refreshAndRetryStateWrite(mirrorName, tp, write, error.name()), RETRY_BACKOFF_MS, error.name());
            // Stale epochs: read the current epochs and retry right away, before another transition of the partition
            // (e.g. an automatic FAILED retry) replaces the pending one
            case FENCED_LEADER_EPOCH, FENCED_STATE_EPOCH -> refreshAndRetryStateWrite(mirrorName, tp, write, error.name());
            default -> {
                log.error("Coordinator write for partition {} failed with error {}", tp, error);
                // Fall back to FAILED when possible. A failed FAILED write, or a write from UNKNOWN (which cannot
                // enter FAILED), is retried instead, so that the partition is not left stuck in its current state.
                MirrorPartitionState cachedState = mirrorCache.getPartitionMetadata(mirrorPartition(mirrorName, tp)).state();
                if (state != MirrorPartitionState.FAILED && cachedState != MirrorPartitionState.UNKNOWN) {
                    clearPendingTransition(tp, state);
                    failPartition(mirrorName, tp, error.message());
                } else {
                    scheduleRetry(tp.toString(), () -> refreshAndRetryStateWrite(mirrorName, tp, write, error.name()),
                            RETRY_BACKOFF_MS, error.name());
                }
            }
        }
    }

    /**
     * Installs the metadata of a transition accepted by the coordinator in the cache, and runs the action of the new
     * state if the cache now holds it. A newer read or write may already have superseded it, in which case that one
     * owns the action.
     */
    private void applyAcceptedTransition(String mirrorName, TopicPartition tp, MirrorPartition mp,
                                         MirrorPartitionState state,
                                         WriteMirrorStatesResponseData.PartitionResult result) {
        mirrorCache.updatePartitionMetadata(mp, MirrorMetadataUtils.toPartitionMetadata(result));
        MirrorPartitionMetadata cached = mirrorCache.getPartitionMetadata(mp);
        if (cached.stateEpoch() == result.stateEpoch() && cached.state() == state) {
            runStateAction(mirrorName, tp, state);
        }
    }

    private void clearPendingTransition(TopicPartition tp, MirrorPartitionState state) {
        pendingStateTransitions.computeIfPresent(tp, (key, pending) -> pending.targetState() == state ? null : pending);
    }

    private void refreshAndRetryStateWrite(String mirrorName, TopicPartition tp, MirrorStateWrite write, String reason) {
        log.warn("Refreshing and retrying state write for partition {}. Reason: {}", tp, reason);
        refreshPartitionState(mirrorName, tp, mpm -> {
            PendingTransition pending = pendingStateTransitions.get(tp);
            MirrorPartitionState curState = pending != null ? pending.targetState() : null;
            if (curState != write.state()) {
                log.debug("Skipping transition to {} for partition {}. Reason: Already transitioning to {}.",
                        write.state(), tp, curState);
                return;
            }
            // Another write already moved the partition to this state and owns its action, which must not run twice
            if (mpm.state() == write.state() && mpm.stateEpoch() != write.stateEpoch()) {
                log.debug("Skipping transition to {} for partition {}. Reason: Already applied at stateEpoch {}.",
                        write.state(), tp, mpm.stateEpoch());
                return;
            }
            retryStateWrite(mirrorName, tp, write);
        });
    }

    private void refreshPartitionState(String mirrorName, TopicPartition tp,
                                       Consumer<MirrorPartitionMetadata> onRefreshed) {
        Runnable retry = () -> refreshPartitionState(mirrorName, tp, onRefreshed);
        coordSender.readStates(mirrorName, Map.of(tp.topic(), Set.of(tp.partition()))).thenAccept(data -> {
            // As for writes, a top-level error leaves the partition without a result, and both that and a
            // per-partition error mean that the read must be retried
            var partitionResult = MirrorMetadataUtils.findPartitionResult(data, tp.topic(), tp.partition());
            if (partitionResult == null || partitionResult.errorCode() != Errors.NONE.code()) {
                String reason = data.errorCode() != Errors.NONE.code()
                        ? "Refresh read failed with error " + Errors.forCode(data.errorCode())
                        : "Refresh read returned no usable state";
                scheduleRetry(tp.toString(), retry, RETRY_BACKOFF_MS, reason);
                return;
            }
            MirrorPartition mp = mirrorPartition(mirrorName, tp);
            onRefreshed.accept(mirrorCache.getPartitionMetadata(mp));
        });
    }

    private void retryStateWrite(String mirrorName, TopicPartition tp, MirrorStateWrite write) {
        // Only the epochs are updated, so that the retry keeps the intent of the original write (e.g. a retry reset)
        MirrorStateWrite retry = new MirrorStateWrite(write.partition(), write.state(),
                MirrorMetadataUtils.getLeaderEpoch(metadataImage, tp),
                mirrorCache.getPartitionMetadata(mirrorPartition(mirrorName, tp)).stateEpoch(),
                write.lastMirror(), write.errorMessage(), write.retryAttempt(), write.nonRetryable());
        sendStateWrites(mirrorName, Map.of(tp.topic(), Set.of(retry)));
    }

    /**
     * Resets the retry metadata of a partition in MIRRORING after a successful fetch. The cache is updated only once the
     * coordinator accepts the reset. A failed reset is not retried here: the cache still shows the failure metadata, so
     * the next successful fetch sends it again. At most one reset per partition is in flight.
     */
    @SuppressWarnings("NPathComplexity")
    public void maybeResetRetries(String mirrorName, TopicPartition tp) {
        MirrorPartition mp = mirrorPartition(mirrorName, tp);
        MirrorPartitionMetadata existing = mirrorCache.getPartitionMetadata(mp);
        MirrorPartitionState state = existing.state();
        if (state != MirrorPartitionState.MIRRORING) {
            log.debug("Skipping failed state clearance for partition {}. Reason: Current state is {}.", tp, state);
            return;
        }

        if (existing.retryAttempt() == 0 && existing.errorMessage().isEmpty() && existing.previousState() == MirrorPartitionState.UNKNOWN) {
            log.debug("Skipping failed state clearance for partition {}. Reason: Current state is up-to-date.", tp);
            return;
        }
        if (!pendingRetryResets.add(tp)) {
            return;
        }

        MirrorStateWrite write = new MirrorStateWrite(tp.partition(), state, MirrorMetadataUtils.getLeaderEpoch(metadataImage, tp),
                existing.stateEpoch(), null, null, (short) 0, false);
        coordSender.writeStates(mirrorName, Map.of(tp.topic(), Set.of(write)))
            .thenAccept(data -> {
                var result = MirrorMetadataUtils.findPartitionResult(data, tp.topic(), tp.partition());
                Errors error = MirrorMetadataUtils.getWriteError(data, result);
                if (result != null && error == Errors.NONE) {
                    applyAcceptedTransition(mirrorName, tp, mp, state, result);
                } else if (error == Errors.FENCED_LEADER_EPOCH || error == Errors.FENCED_STATE_EPOCH) {
                    // Refresh the stale cache entry, so that the next reset carries the current epochs
                    refreshPartitionState(mirrorName, tp, mpm -> { });
                } else {
                    log.debug("Retry reset for partition {} was not applied: {}", tp, error);
                }
            })
            .whenComplete((v, ex) -> pendingRetryResets.remove(tp));
    }

    /**
     * Runs the action of the state the partition has just entered. Each state triggers a specific action.
     * Called only once the transition has been accepted by the coordinator and applied to the cache.
     */
    private void runStateAction(String mirrorName, TopicPartition tp, MirrorPartitionState state) {
        switch (state) {
            case LOG_ALIGNMENT -> handleLogAlignment(mirrorName, tp);
            case EPOCH_FENCING -> handleEpochFencing(mirrorName, tp);
            case ULE_RECOVERY -> handleUleRecovery(mirrorName, tp);
            case MIRRORING, PAUSED, STOPPED -> applyDesiredState(mirrorName, tp, state);
            case PAUSING -> handlePausing(mirrorName, tp);
            case STOPPING -> handleStopping(mirrorName, tp);
            case FAILED -> handleFailed(mirrorName, tp);
            default -> throw new IllegalArgumentException("Illegal state transition to " + state);
        }
    }

    /**
     * Runs on entering a steady state (MIRRORING, PAUSED or STOPPED). A desired state change requested while the
     * partition was transitioning may have been dropped (e.g. its write was fenced or failed, and the automatic FAILED
     * retry recovered to the previous state), so it is applied now. Otherwise, MIRRORING starts the fetchers.
     */
    private void applyDesiredState(String mirrorName, TopicPartition tp, MirrorPartitionState state) {
        MirrorPartitionState desiredState = MirrorMetadataUtils.getDesiredMirrorState(metadataImage, tp.topic());
        Optional<MirrorPartitionState> target =
                MirrorPartitionFSM.nextState(MirrorPartitionState.UNKNOWN, state, desiredState);
        if (target.isPresent()) {
            transitionTo(mirrorName, tp, target.get());
        } else if (state == MirrorPartitionState.MIRRORING) {
            replicaManagerSupplier.get().maybeCreateMirrorFetchers(mirrorName, Set.of(tp));
        }
    }

    private void handleLogAlignment(String mirrorName, TopicPartition topicPartition) {
        // Checked before truncation, which must not run on tiered storage partitions.
        // This also covers partitions starting from UNKNOWN, which reconcileDesiredState cannot fail directly.
        if (failIfTieredStorageEnabled(mirrorName, topicPartition)) {
            return;
        }
        final Consumer<TopicPartition> callback =
                tp -> transitionTo(mirrorName, tp, MirrorPartitionState.MIRRORING);
        log.info("Scheduling truncation to last known position for partition {}", topicPartition);
        scheduler.scheduleOnce("truncation-" + mirrorName + "-" + topicPartition,
                () -> {
                    try {
                        var sourceMirrors = listSourceMirrors(mirrorName);
                        Optional<String> loopingMirror = MirrorMetadataUtils.findLoopingSourceMirror(
                                clusterId, topicPartition.topic(), sourceMirrors);
                        if (loopingMirror.isPresent()) {
                            log.error("Mirror loop detected for mirror {}: source mirror {} is already mirroring topic {}",
                                    mirrorName, loopingMirror.get(), topicPartition.topic());
                            failPartition(mirrorName, topicPartition, "Detected mirror loop for mirror: " + mirrorName);
                            return;
                        }
                        fetchLastMirrorEpochs(mirrorName, topicPartition, sourceMirrors)
                                .whenComplete((offsetEpochs, rawError) -> {
                                    if (rawError != null) {
                                        Throwable error = MirrorMetadataUtils.unwrapCompletionException(rawError);
                                        Throwable root = error.getCause() != null ? error.getCause() : error;
                                        if (error instanceof UnsupportedVersionException
                                                || root instanceof UnsupportedVersionException) {
                                            log.warn("The source cluster doesn't support DescribeClusterMirror API. " +
                                                    "Replication will be one-way without failback.");
                                            replicaManagerSupplier.get().truncateForMirrorAlignment(
                                                    Map.of(topicPartition, new LastMirror(-1L, -1)), callback);
                                        } else {
                                            log.warn("Failed to truncate {} to last known position", topicPartition, error);
                                            failPartition(mirrorName, topicPartition, error.getMessage());
                                        }
                                        return;
                                    }
                                    if (!offsetEpochs.containsKey(topicPartition)) {
                                        log.info("No epoch returned for {}, mirroring from scratch", topicPartition);
                                        offsetEpochs.put(topicPartition, new LastMirror(-1L, -1));
                                    }
                                    replicaManagerSupplier.get().truncateForMirrorAlignment(
                                            offsetEpochs, callback);
                                });
                    } catch (Exception e) {
                        log.warn("Failed to truncate to last known position for mirror {}", mirrorName, e);
                        failPartition(mirrorName, topicPartition, e.getMessage());
                    }
                }, 0);
    }

    /**
     * Lists the cluster mirrors configured on the source cluster, including their active topic names.
     * Used before mirroring to detect mirror loops and during truncation to validate that source
     * partitions are stopped. Blocks for up to the request timeout.
     */
    private Collection<ClusterMirrorListing> listSourceMirrors(String mirrorName) {
        Admin srcAdmin = sourceSyncer.getOrCreateSourceAdmin(mirrorName);
        try {
            return srcAdmin
                    .listClusterMirrors(new ListClusterMirrorsOptions())
                    .all().get(brokerConfig.requestTimeoutMs(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof UnsupportedVersionException) {
                log.info("Source cluster does not support listClusterMirrors for mirror {}. " +
                        "Skipping mirror loop check.", mirrorName);
                return List.of();
            }
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            throw new IllegalStateException("Failed to list cluster mirrors from source for mirror "
                    + mirrorName, cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Failed to list cluster mirrors from source for mirror "
                    + mirrorName, e);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to list cluster mirrors from source for mirror "
                    + mirrorName, e);
        }
    }

    /**
     * Sends a last mirror epoch (LME) lookup request to the source cluster.
     * The log output is used by test_failover_failback test to verify failback behavior.
     */
    private CompletionStage<Map<TopicPartition, LastMirror>> fetchLastMirrorEpochs(
            String mirrorName, TopicPartition tp, Collection<ClusterMirrorListing> sourceMirrors) {
        Admin admin = sourceSyncer.getOrCreateSourceAdmin(mirrorName);
        log.info("Sending LME lookup request for partition {} in mirror {}", tp, mirrorName);

        Map<String, List<Integer>> topicPartitions = Map.of(tp.topic(), List.of(tp.partition()));
        DescribeClusterMirrorsOptions options = new DescribeClusterMirrorsOptions()
                .clusterId(clusterId)
                .includeMirrorState(true);
        DescribeClusterMirrorsResult result = admin.describeClusterMirrors(null, topicPartitions, options);

        var describeFuture = result.allDescriptions().toCompletionStage().toCompletableFuture();
        var lastMirrorEpochFuture = result.lastMirrorEpochs().toCompletionStage().toCompletableFuture();
        return describeFuture.thenApply(desc -> {
            MirrorMetadataUtils.checkReverseMirrorsStopped(clusterId, desc, sourceMirrors, tp);
            return null;
        })
        .thenCompose(__ -> lastMirrorEpochFuture)
        .thenApply(lastMirrorEpochs -> {
            // This log format is used in cluster_mirroring_test.test_failove_failback,
            // so the system test needs to be updated in case of changes
            log.info("Received LME lookup response for partition {} in mirror {}: {}",
                    tp, mirrorName, lastMirrorEpochs);
            return lastMirrorEpochs;
        })
        .orTimeout(brokerConfig.requestTimeoutMs(), TimeUnit.MILLISECONDS);
    }

    private void handleEpochFencing(String mirrorName, TopicPartition tp) {
        scheduleBumpLeaderEpoch(mirrorName, tp)
                .thenRun(() -> transitionTo(mirrorName, tp, MirrorPartitionState.MIRRORING))
                .exceptionally(ex -> {
                    failPartition(mirrorName, tp, ex.getMessage());
                    return null;
                });
    }

    /** Schedules a source topic metadata refresh followed by a leader epoch bump request. */
    public CompletableFuture<Void> scheduleBumpLeaderEpoch(String mirrorName, TopicPartition tp) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        scheduler.scheduleOnce("bump-leader-epoch-" + tp, () -> {
            List<SourceTopicMetadata> sourceTopicMetadata = sourceSyncer.syncSourceTopicMetadata(mirrorName);
            epochBumper.maybeBumpLeaderEpochs(mirrorName, sourceTopicMetadata, Set.of(tp))
                    .whenComplete((v, ex) -> {
                        if (ex != null) {
                            future.completeExceptionally(ex);
                        } else {
                            future.complete(null);
                        }
                    });
        });
        return future;
    }

    private void handleUleRecovery(String mirrorName, TopicPartition tp) {
        replicaManagerSupplier.get().waitForMirrorReplicaConvergence(tp)
                .whenComplete((v, ex) -> {
                    if (ex == null) {
                        transitionTo(mirrorName, tp, MirrorPartitionState.MIRRORING);
                        return;
                    }
                    // A missing or offline log is not resolved by retrying, so the partition fails permanently
                    Throwable cause = MirrorMetadataUtils.unwrapCompletionException(ex);
                    transitionTo(mirrorName, Set.of(tp), MirrorPartitionState.FAILED, cause.getMessage(),
                            cause instanceof KafkaStorageException);
                });
    }

    private void handlePausing(String mirrorName, TopicPartition tp) {
        replicaManagerSupplier.get().mirrorFetcherManager()
            .removeFetcherForPartitions(CollectionConverters.asScala(Set.of(tp)));
        transitionTo(mirrorName, tp, MirrorPartitionState.PAUSED);
    }

    /**
     * Handles the STOPPING lifecycle as a single pipeline: removes the fetcher, persists the last mirror epoch, bumps
     * the leader epoch, aborts ongoing transactions, writes the PID reset record, and finally transitions to STOPPED.
     * A failure at any step transitions to FAILED, so that the automatic retry resumes the stop.
     */
    private void handleStopping(String mirrorName, TopicPartition tp) {
        CompletableFuture.completedFuture(null)
            .thenApply(v -> removeFetcherAndReadLastMirror(tp))
            // The leader epoch is bumped past the last mirror epoch only once that epoch is persisted
            .thenCompose(lastMirror -> writeLastMirror(mirrorName, tp, lastMirror)
                    .thenCompose(v -> epochBumper.bump(Map.of(tp, Math.addExact(lastMirror.epoch(), 1)))))
            .thenCompose(v -> abortOngoingTransactions(tp))
            .thenCompose(v -> writePidResetRecord(mirrorName, tp))
            .thenAccept(v -> transitionTo(mirrorName, tp, MirrorPartitionState.STOPPED))
            .exceptionally(ex -> {
                // A missing log is not resolved by retrying, so the partition fails permanently. The log is checked
                // rather than the error type, since a coordinator storage error on the last mirror epoch write is
                // reported with the same type, and can be resolved when the coordinator moves
                boolean logMissing = replicaManagerSupplier.get().getLog(tp).isEmpty();
                transitionTo(mirrorName, Set.of(tp), MirrorPartitionState.FAILED,
                        MirrorMetadataUtils.unwrapCompletionException(ex).getMessage(), logMissing);
                return null;
            });
    }

    /** Stops mirroring the partition, and returns its log end, which no longer moves, as the last mirror epoch. */
    private LastMirror removeFetcherAndReadLastMirror(TopicPartition tp) {
        ReplicaManager rm = replicaManagerSupplier.get();
        rm.mirrorFetcherManager().removeFetcherForPartitions(CollectionConverters.asScala(Set.of(tp)));
        var partitionLog = rm.getLog(tp);
        if (partitionLog.isEmpty()) {
            throw new KafkaStorageException("Log of partition " + tp + " is not available");
        }
        return new LastMirror(partitionLog.get().logEndOffset(), partitionLog.get().latestEpoch().orElse(-1));
    }

    /** Persists the last mirror epoch. Every error fails, so that the stop never completes without it. */
    private CompletableFuture<Void> writeLastMirror(String mirrorName, TopicPartition tp, LastMirror lastMirror) {
        MirrorPartition mp = mirrorPartition(mirrorName, tp);
        MirrorStateWrite write = new MirrorStateWrite(tp.partition(), null,
                MirrorMetadataUtils.getLeaderEpoch(metadataImage, tp), mirrorCache.getPartitionMetadata(mp).stateEpoch(),
                lastMirror, null, (short) -1, false);
        return coordSender.writeStates(mirrorName, Map.of(tp.topic(), Set.of(write)))
            .thenAccept(data -> {
                var result = MirrorMetadataUtils.findPartitionResult(data, tp.topic(), tp.partition());
                Errors error = MirrorMetadataUtils.getWriteError(data, result);
                if (error != Errors.NONE) {
                    // Without a result, the top-level message (if any) says why the request failed
                    throw result == null ? error.exception(data.errorMessage()) : error.exception();
                }
                mirrorCache.updatePartitionMetadata(mp, MirrorMetadataUtils.toPartitionMetadata(result));
            });
    }

    /** Aborts the transactions left open in the partition log, as part of stopping. */
    private CompletableFuture<Void> abortOngoingTransactions(TopicPartition tp) {
        ReplicaManager rm = replicaManagerSupplier.get();
        var record = rm.getLog(tp).map(UnifiedLog::buildEndTransactionRecords);
        if (!record.isDefined() || record.get().isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (MemoryRecords memRecords : record.get()) {
            CompletableFuture<Void> batchFuture = new CompletableFuture<>();
            rm.appendRecords(
                    5000L,
                    (short) -1,
                    true,
                    AppendOrigin.COORDINATOR,
                    CollectionConverters.asScala(Map.of(rm.topicIdPartition(tp), memRecords)),
                    partitionResponses -> {
                        batchFuture.complete(null);
                        return null;
                    },
                    ignored -> null,
                    RequestLocal.noCaching(),
                    CollectionConverters.asScala(Map.of()));
            futures.add(batchFuture);
        }
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new));
    }

    /** Appends the PID reset record that ends the mirrored producer state, retrying until it succeeds. */
    private CompletableFuture<Void> writePidResetRecord(String mirrorName, TopicPartition tp) {
        String sourceClusterId = MirrorMetadataUtils.getSourceClusterId(metadataCache, mirrorName);
        if (sourceClusterId == null) {
            log.warn("Source cluster ID not available for mirror {}. Skipping PID reset record.", mirrorName);
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        appendPidResetRecord(tp, time.milliseconds())
                .whenComplete((v, ex) -> {
                    if (ex != null) {
                        scheduleRetry(tp.toString() + "-pid-reset",
                                () -> writePidResetRecord(mirrorName, tp).thenAccept(r -> result.complete(null)),
                                5000, "PID reset record write failed: " + ex.getMessage());
                    } else {
                        result.complete(null);
                    }
                });
        return result;
    }

    /** Appends a single PID reset record to the partition log. */
    private CompletableFuture<Void> appendPidResetRecord(TopicPartition tp, long timestampMs) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        ReplicaManager rm = replicaManagerSupplier.get();
        CompletableFuture<ProduceResponse.PartitionResponse> future = new CompletableFuture<>();
        MirrorPidResetRecord pidResetRecord = new MirrorPidResetRecord()
                .setVersion(ControlRecordUtils.MIRROR_PID_RESET_CURRENT_VERSION);
        try {
            var topicIdPartition = rm.topicIdPartition(tp);
            int bufferSize = DefaultRecordBatch.RECORD_BATCH_OVERHEAD + 256;
            ByteBuffer buffer = ByteBuffer.allocate(bufferSize);
            MemoryRecords records = MemoryRecords.withMirrorPidResetRecord(
                    0, timestampMs, 0, buffer, pidResetRecord);
            rm.appendRecords(
                    5000L,
                    (short) -1,
                    true,
                    AppendOrigin.COORDINATOR,
                    CollectionConverters.asScala(Map.of(topicIdPartition, records)),
                    partitionResponses -> {
                        partitionResponses.foreach(partitionRes -> {
                            future.complete(partitionRes._2);
                            return null;
                        });
                        return null;
                    },
                    ignored -> null,
                    RequestLocal.noCaching(),
                    CollectionConverters.asScala(Map.of()));
        } catch (Exception e) {
            future.completeExceptionally(e);
        }
        future.whenComplete((pr, ex) -> {
            if (ex != null) {
                result.completeExceptionally(ex);
            } else if (pr == null || pr.error.code() != 0) {
                String errorMsg = pr != null ? pr.error.message() : "no response";
                result.completeExceptionally(new RuntimeException(
                        "PID reset record error for partition " + tp + ": " + errorMsg));
            } else {
                result.complete(null);
            }
        });
        return result;
    }

    private void handleFailed(String mirrorName, TopicPartition tp) {
        log.info("Scheduling failed state recovery for partition {}", tp);
        ClusterMirrorBrokerConfig mirrorConfig = brokerConfig.mirrorBrokerConfig();
        short maxAttempts = mirrorConfig.failedRetryMaxAttempts();
        MirrorPartition mp = mirrorPartition(mirrorName, tp);
        MirrorPartitionMetadata mpm = mirrorCache.getPartitionMetadata(mp);
        short attempt = mpm.retryAttempt() != 0 ? mpm.retryAttempt() : (short) 1;
        if (attempt == NON_RETRYABLE_ERROR) {
            log.debug("Skipping retry for partition {} (non-retryable error)", tp);
            return;
        }
        if (attempt >= maxAttempts) {
            log.error("Partition {} exceeded max retry attempts ({}), requires manual intervention",
                tp, maxAttempts);
            return;
        }
        ExponentialBackoff backoff = new ExponentialBackoff(
            mirrorConfig.failedRetryInitialBackoffMs(),
            CommonClientConfigs.RETRY_BACKOFF_EXP_BASE,
            mirrorConfig.failedRetryMaxBackoffMs(),
            CommonClientConfigs.RETRY_BACKOFF_JITTER);
        long delay = backoff.backoff(attempt);
        if (mpm.previousState() == MirrorPartitionState.UNKNOWN) {
            // The state machine only allows leaving FAILED to a known previous state
            log.error("Partition {} has no previous state to recover to, requires manual intervention", tp);
            return;
        }
        MirrorPartitionState previousState = mpm.previousState();
        int failedStateEpoch = mpm.stateEpoch();
        scheduleRetry(tp.toString(),
            () -> {
                // Scheduled retries are not cancelled, so skip if the partition moved on in the meantime
                // (e.g. stopped, manually recovered, or failed again with a newer retry scheduled)
                MirrorPartitionMetadata current = mirrorCache.getPartitionMetadata(mp);
                if (current.state() != MirrorPartitionState.FAILED || current.stateEpoch() != failedStateEpoch) {
                    log.debug("Skipping stale retry for partition {}. Reason: Current state is {} at stateEpoch {}.",
                            tp, current.state(), current.stateEpoch());
                    return;
                }
                // A desired state change requested while failing may have been dropped (e.g. its write was fenced
                // by this failure), so apply it directly when allowed (only a stop leaves FAILED for another state),
                // instead of recovering to a state that may fail again
                Optional<MirrorPartitionState> target = MirrorPartitionFSM.nextState(previousState,
                        MirrorPartitionState.FAILED, MirrorMetadataUtils.getDesiredMirrorState(metadataImage, tp.topic()));
                transitionTo(mirrorName, tp, target.orElse(previousState));
            },
            delay, "Retry #" + attempt + " targeting " + previousState);
    }

    private boolean failIfTieredStorageEnabled(String mirrorName, TopicPartition tp) {
        var partitionLog = replicaManagerSupplier.get().getLog(tp);
        if (partitionLog.isDefined() && partitionLog.get().remoteLogEnabled()) {
            transitionTo(mirrorName, Set.of(tp), MirrorPartitionState.FAILED,
                    "Mirroring is not supported for partitions with tiered storage enabled", true);
            return true;
        }
        return false;
    }

    /** Checks that every partition of the mirror's topics is stopped. */
    public CompletableFuture<Optional<Errors>> validateDeleteClusterMirror(DeleteClusterMirrorRequestData data) {
        return requestValidator.validateDeleteClusterMirror(data);
    }

    /** Checks that each partition can start mirroring. */
    public CompletableFuture<Optional<Errors>> validateStartMirrorTopics(StartMirrorTopicsRequestData data) {
        return requestValidator.validateStartMirrorTopics(data);
    }

    /** Checks that each partition can be stopped. */
    public CompletableFuture<Optional<Errors>> validateStopMirrorTopics(StopMirrorTopicsRequestData data) {
        return requestValidator.validateStopMirrorTopics(data);
    }

    /** Checks that each partition can be paused. */
    public CompletableFuture<Optional<Errors>> validatePauseMirrorTopics(PauseMirrorTopicsRequestData data) {
        return requestValidator.validatePauseMirrorTopics(data);
    }

    /** Checks that each partition is paused. */
    public CompletableFuture<Optional<Errors>> validateResumeMirrorTopics(ResumeMirrorTopicsRequestData data) {
        return requestValidator.validateResumeMirrorTopics(data);
    }

    /** Resolves topic patterns from source cluster and fetches their descriptions. */
    public CompletableFuture<Map<String, TopicDescription>> resolveSourceTopicPatterns(
            String mirrorName, List<String> topicPatterns) {
        if (topicPatterns == null || topicPatterns.isEmpty()) {
            return CompletableFuture.completedFuture(Map.of());
        }
        Admin srcAdmin = sourceSyncer.getOrCreateSourceAdmin(mirrorName);

        return srcAdmin.listTopics().names().toCompletionStage().toCompletableFuture()
                .thenCompose(allSourceTopics -> {
                    Set<String> matched = PatternUtils.matchTopicPatterns(allSourceTopics, topicPatterns);
                    if (matched.isEmpty()) {
                        return CompletableFuture.completedFuture(Map.of());
                    }

                    // Filter out topics matching the mirror's topics.exclude config
                    ClusterMirrorConfig mirrorConfig = MirrorMetadataUtils.getMirrorConfig(metadataCache, mirrorName);
                    Pattern excludePattern = mirrorConfig.topicsExcludePattern();
                    matched.removeIf(t -> !PatternUtils.isIncluded(t, null, excludePattern));
                    if (matched.isEmpty()) {
                        return CompletableFuture.completedFuture(Map.of());
                    }

                    return srcAdmin.describeTopics(matched).allTopicNames()
                            .toCompletionStage().toCompletableFuture();
                });
    }

    /** Resolves topic patterns from destination cluster, filtered by state and excluding existing names. */
    public Set<String> resolveMirrorTopicPatterns(String mirrorName, List<String> topicPatterns,
                                                  Set<MirrorPartitionState> states, Set<String> existingNames) {
        if (topicPatterns == null || topicPatterns.isEmpty()) {
            return Set.of();
        }
        Set<String> mirrorTopics = MirrorMetadataUtils.getMirrorTopics(metadataImage, mirrorName, states);
        Set<String> resolved = PatternUtils.matchTopicPatterns(mirrorTopics, topicPatterns);
        resolved.removeAll(existingNames);
        return resolved;
    }

    /**
     * Moves the FAILED partitions of the given topics back to their previous state with a reset retry count, before
     * the recover request is forwarded, so that the next reconciliation starts from a fresh retry sequence. Failures
     * are only logged, so that the request is still forwarded and the partitions written so far are reconciled.
     */
    @SuppressWarnings("NPathComplexity")
    public CompletableFuture<Void> recoverFailedPartitions(String mirrorName, Set<String> topics) {
        if (!coordSender.isInitialized()) {
            return CompletableFuture.completedFuture(null);
        }

        Map<String, Set<Integer>> partitions = new HashMap<>();
        for (String topic : topics) {
            TopicImage topicImage = metadataImage.topics().getTopic(topic);
            if (topicImage != null) {
                for (int i = 0; i < topicImage.partitions().size(); i++) {
                    partitions.computeIfAbsent(topic, k -> new HashSet<>()).add(i);
                }
            }
        }
        if (partitions.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }

        return coordSender.readStates(mirrorName, partitions)
                .thenCompose(data -> {
                    if (data.errorCode() != Errors.NONE.code()) {
                        log.warn("Failed to read states before recovery for mirror {}: {}",
                                mirrorName, Errors.forCode(data.errorCode()));
                    }

                    // Build the recovery writes from the coordinator state just read into the cache
                    Map<String, Set<MirrorStateWrite>> writes = new HashMap<>();
                    for (String topic : topics) {
                        TopicImage topicImage = metadataImage.topics().getTopic(topic);
                        if (topicImage == null) {
                            continue;
                        }
                        for (int i = 0; i < topicImage.partitions().size(); i++) {
                            MirrorPartition mp = new MirrorPartition(mirrorName, topicImage.id(), i);
                            MirrorPartitionMetadata mpm = mirrorCache.getPartitionMetadata(mp);
                            if (mpm.state() == MirrorPartitionState.FAILED
                                    && mpm.previousState() != MirrorPartitionState.UNKNOWN) {
                                // Same leader epoch as regular writes, so that the coordinator fencing check stays meaningful
                                int leaderEpoch = MirrorMetadataUtils.getLeaderEpoch(metadataImage, new TopicPartition(topic, i));
                                MirrorStateWrite write = new MirrorStateWrite(i, mpm.previousState(),
                                        leaderEpoch, mpm.stateEpoch(), null, null, (short) 0, false);
                                writes.computeIfAbsent(topic, k -> new HashSet<>()).add(write);
                            }
                        }
                    }
                    if (writes.isEmpty()) {
                        return CompletableFuture.<Void>completedFuture(null);
                    }
                    return coordSender.writeStates(mirrorName, writes).thenAccept(writeData -> {
                        // A top-level error only concerns some partitions, since local and remote results are merged
                        if (writeData.errorCode() != Errors.NONE.code()) {
                            log.warn("Failed to write recover states for mirror {}: {}",
                                    mirrorName, Errors.forCode(writeData.errorCode()));
                        }
                        // Accepted writes are installed in the cache, like any accepted transition, so that it does
                        // not keep showing FAILED until the next read
                        writeData.topics().forEach(t -> t.partitions().forEach(p -> {
                            if (p.errorCode() != Errors.NONE.code()) {
                                log.warn("Failed to write recover state for partition {}-{}: {}",
                                        t.topicName(), p.partitionIndex(), Errors.forCode(p.errorCode()));
                            } else {
                                mirrorCache.updatePartitionMetadata(
                                        mirrorPartition(mirrorName, new TopicPartition(t.topicName(), p.partitionIndex())),
                                        MirrorMetadataUtils.toPartitionMetadata(p));
                            }
                        }));
                    });
                });
    }

    /**
     * Returns whether records of the given partition can be deleted:
     * true if its topic is not a mirror topic, or the partition is stopped.
     */
    public boolean isDeleteRecordsAllowed(TopicPartition tp) {
        MetadataImage currentImage = metadataImage;
        TopicImage topicImage = currentImage.topics().getTopic(tp.topic());

        // This shouldn't happen because we validate topic existence before.
        // We perform the check anyway to avoid an NPE.
        if (topicImage == null) {
            return false;
        }

        if (topicImage.mirrorName() == null || topicImage.mirrorName().isBlank()) {
            return true;
        }

        if (topicImage.desiredMirrorState() != MirrorPartitionState.STOPPED.value()) {
            return false;
        }

        MirrorPartition mp = new MirrorPartition(topicImage.mirrorName(), topicImage.id(), tp.partition());
        return mirrorCache.getPartitionMetadata(mp).state() == MirrorPartitionState.STOPPED;
    }

    public Set<String> getConfiguredMirrors() {
        return MirrorMetadataUtils.getConfiguredMirrors(metadataImage);
    }

    public Set<String> getMirrorTopics(String mirrorName, Set<MirrorPartitionState> includeStates) {
        return MirrorMetadataUtils.getMirrorTopics(metadataImage, mirrorName, includeStates);
    }

    public Map<String, Set<Integer>> getMirrorTopicPartitions(String mirrorName) {
        return MirrorMetadataUtils.getMirrorTopicPartitions(metadataImage, mirrorName);
    }

    public CompletableFuture<ReadMirrorStatesResponse> readStatesFromRemoteCoordinators(
            String mirrorName, Map<String, Set<Integer>> partitions) {
        return coordSender.readStatesFromRemoteCoordinators(mirrorName, partitions);
    }

    public CompletableFuture<ReadMirrorOffsetsResponse> readOffsetsFromRemoteLeaders(
            String mirrorName, Map<String, Set<Integer>> partitions) {
        return coordSender.readOffsetsFromRemoteLeaders(mirrorName, partitions);
    }

    public void scheduleOnceSourceTopicMetadataSync(String mirrorName) {
        sourceSyncer.scheduleOnceSourceTopicMetadataSync(mirrorName);
    }

    public void scheduleSourceClusterMetadataSync(long intervalMs) {
        sourceSyncer.scheduleSourceClusterMetadataSync(intervalMs);
    }

    private void transitionTo(String mirrorName, TopicPartition tp, MirrorPartitionState targetState) {
        transitionTo(mirrorName, Set.of(tp), targetState, null, false);
    }

    private void failPartition(String mirrorName, TopicPartition tp, String errorMessage) {
        transitionTo(mirrorName, Set.of(tp), MirrorPartitionState.FAILED, errorMessage, false);
    }

    private MirrorPartition mirrorPartition(String mirrorName, TopicPartition tp) {
        return MirrorMetadataUtils.mirrorPartition(metadataCache, mirrorName, tp.topic(), tp.partition());
    }

    private void scheduleRetry(String name, Runnable callback, long delayMs, String reason) {
        MirrorMetadataUtils.scheduleRetry(scheduler, log, name, callback, delayMs, reason);
    }

    /**
     * A transition requested through {@link #transitionTo}.
     *
     * @param targetState the requested state.
     * @param stateEpoch  the cached state epoch when the transition was requested.
     */
    record PendingTransition(MirrorPartitionState targetState, int stateEpoch) {
        /**
         * Whether a request for {@code target} repeats this transition: its write is still in flight (cache
         * unchanged), or the cache shows the target state (side effects running or done). If the cache moved to
         * another state through a different write (e.g. manual recovery), this entry is stale.
         */
        boolean suppresses(MirrorPartitionState target, MirrorPartitionMetadata current) {
            return targetState == target
                    && (current.stateEpoch() == stateEpoch || current.state() == target);
        }
    }
}
