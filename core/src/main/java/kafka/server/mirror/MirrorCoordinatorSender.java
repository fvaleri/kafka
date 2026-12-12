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
import kafka.server.NetworkUtils;

import org.apache.kafka.clients.ClientResponse;
import org.apache.kafka.clients.KafkaClient;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.CoordinatorLoadInProgressException;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.message.ReadMirrorOffsetsRequestData;
import org.apache.kafka.common.message.ReadMirrorOffsetsResponseData;
import org.apache.kafka.common.message.ReadMirrorStatesRequestData;
import org.apache.kafka.common.message.ReadMirrorStatesResponseData;
import org.apache.kafka.common.message.WriteMirrorStatesRequestData;
import org.apache.kafka.common.message.WriteMirrorStatesResponseData;
import org.apache.kafka.common.metrics.Metrics;
import org.apache.kafka.common.mirror.LastMirror;
import org.apache.kafka.common.network.ListenerName;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.ReadMirrorOffsetsRequest;
import org.apache.kafka.common.requests.ReadMirrorOffsetsResponse;
import org.apache.kafka.common.requests.ReadMirrorStatesRequest;
import org.apache.kafka.common.requests.ReadMirrorStatesResponse;
import org.apache.kafka.common.requests.WriteMirrorStatesRequest;
import org.apache.kafka.common.requests.WriteMirrorStatesResponse;
import org.apache.kafka.common.utils.LogContext;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.coordinator.mirror.ClusterMirrorCoordinator.MirrorStateWrite;
import org.apache.kafka.coordinator.mirror.MetadataManagerBridge.CoordinatorReader;
import org.apache.kafka.coordinator.mirror.MetadataManagerBridge.CoordinatorWriter;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.metadata.MetadataCache;
import org.apache.kafka.server.mirror.MirrorPartition;
import org.apache.kafka.server.mirror.MirrorPartitionMetadata;
import org.apache.kafka.server.mirror.MirrorPartitionState;
import org.apache.kafka.server.util.InterBrokerSendThread;
import org.apache.kafka.server.util.RequestAndCompletionHandler;

import org.slf4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.apache.kafka.common.internals.Topic.MIRROR_STATE_TOPIC_NAME;

/**
 * Routes read and write requests to the local or remote coordinator.
 * Created by MirrorMetadataManager.
 */
@SuppressWarnings("ClassFanOutComplexity")
class MirrorCoordinatorSender {
    private final Logger log;
    private final KafkaConfig brokerConfig;
    private final int nodeId;
    private final Supplier<MetadataImage> metadataImageSupplier;
    private final MirrorMetadataCache mirrorCache;
    private final MetadataCache metadataCache;
    private final Metrics metrics;
    private final Time time;

    // Set once by startup, when the coordinator starts up
    private volatile Optional<Function<MirrorPartition, Integer>> coordPartFinder = Optional.empty();
    private volatile Optional<CoordinatorReader> coordinatorReader = Optional.empty();
    private volatile Optional<CoordinatorWriter> coordinatorWriter = Optional.empty();
    private volatile MirrorInterBrokerSender interBrokerSender;

    MirrorCoordinatorSender(KafkaConfig brokerConfig,
                            Supplier<MetadataImage> metadataImageSupplier,
                            MirrorMetadataCache mirrorCache,
                            MetadataCache metadataCache,
                            Metrics metrics,
                            Time time) {
        this.brokerConfig = brokerConfig;
        this.nodeId = brokerConfig.nodeId();
        this.log = MirrorMetadataUtils.logContext(MirrorCoordinatorSender.class, nodeId)
                .logger(MirrorCoordinatorSender.class);
        this.metadataImageSupplier = metadataImageSupplier;
        this.mirrorCache = mirrorCache;
        this.metadataCache = metadataCache;
        this.metrics = metrics;
        this.time = time;
    }

    /**
     * Starts routing requests, once the coordinator starts up. The partition finder is set last, so that
     * {@link #isInitialized} implies that the local reader and writer are set too.
     */
    void startup(Function<MirrorPartition, Integer> coordPartFinder,
                 CoordinatorReader coordinatorReader,
                 CoordinatorWriter coordinatorWriter) {
        this.coordinatorReader = Optional.of(coordinatorReader);
        this.coordinatorWriter = Optional.of(coordinatorWriter);
        this.coordPartFinder = Optional.of(coordPartFinder);
        String name = MirrorInterBrokerSender.class.getSimpleName()  + " brokerId=" + nodeId;
        this.interBrokerSender = new MirrorInterBrokerSender(name,
                NetworkUtils.buildNetworkClient(MirrorCoordinatorSender.class.getSimpleName(),
                        brokerConfig, metrics, time, new LogContext(name)),
                brokerConfig.requestTimeoutMs(), Time.SYSTEM);
        interBrokerSender.start();
    }

    void shutdown() throws InterruptedException {
        if (interBrokerSender != null) {
            interBrokerSender.shutdown();
        }
    }

    boolean isInitialized() {
        return coordPartFinder.isPresent();
    }

    boolean isLocalCoordinatorFor(String mirrorName, Uuid topicId, int partition) {
        MetadataImage image = metadataImageSupplier.get();
        if (image.topics().getTopic(MIRROR_STATE_TOPIC_NAME) != null && coordPartFinder.isPresent()) {
            int coordId = image.topics().getTopic(MIRROR_STATE_TOPIC_NAME)
                    .partitions().get(coordPartFinder.get().apply(
                            new MirrorPartition(mirrorName, topicId, partition))).leader;
            return coordId == nodeId;
        }
        return false;
    }

    /**
     * Resolves the coordinator node for a partition via local metadata.
     * Returns {@link Node#noNode()} if metadata is unavailable.
     */
    private Node findCoordinatorNode(MirrorPartition mp) {
        try {
            if (coordPartFinder.isEmpty() || !metadataCache.contains(MIRROR_STATE_TOPIC_NAME)) {
                return Node.noNode();
            }

            var listenerName = brokerConfig.interBrokerListenerName();
            List<MetadataResponseData.MetadataResponseTopic> topicMetadata = metadataCache.getTopicMetadata(
                    Set.of(MIRROR_STATE_TOPIC_NAME), listenerName, false, false);

            if (topicMetadata == null || topicMetadata.isEmpty() || topicMetadata.get(0).errorCode() != Errors.NONE.code()) {
                return Node.noNode();
            }

            int partition = coordPartFinder.get().apply(mp);
            return topicMetadata.get(0).partitions().stream()
                    .filter(p -> p.partitionIndex() == partition && p.leaderId() != MetadataResponse.NO_LEADER_ID)
                    .findFirst()
                    .flatMap(p -> metadataCache.getAliveBrokerNode(p.leaderId(), listenerName))
                    .orElse(Node.noNode());
        } catch (Exception e) {
            log.warn("Exception while getting mirror coordinator", e);
            return Node.noNode();
        }
    }

    // ===== ROUTED OPERATIONS ========================================================================================

    /**
     * Reads mirror partition states from the coordinators hosting them, local or remote, and installs the read states
     * in the cache before the returned future completes. Failures are reported as error codes, never as exceptions: a failed request sets the
     * top-level error, and its partitions are missing from the response, as are partitions whose coordinator is not
     * available. Callers should treat a requested partition without a result as not read.
     */
    CompletableFuture<ReadMirrorStatesResponseData> readStates(String mirrorName, Map<String, Set<Integer>> partitions) {
        Map<String, Set<Integer>> localPartitions = new HashMap<>();
        Map<String, Set<Integer>> remotePartitions = new HashMap<>();
        partitions.forEach((topic, parts) -> parts.forEach(part ->
                (isLocalCoordinatorFor(mirrorName, metadataCache.getTopicId(topic), part) ? localPartitions : remotePartitions)
                        .computeIfAbsent(topic, k -> new HashSet<>()).add(part)));

        CompletableFuture<ReadMirrorStatesResponseData> localFuture = localPartitions.isEmpty()
                ? CompletableFuture.completedFuture(new ReadMirrorStatesResponseData())
                : readStatesFromLocalCoordinator(mirrorName, localPartitions)
                        .handle((res, ex) -> ex != null ? readFailureResponse(ex) : res.data());
        CompletableFuture<ReadMirrorStatesResponseData> remoteFuture = remotePartitions.isEmpty()
                ? CompletableFuture.completedFuture(new ReadMirrorStatesResponseData())
                : readStatesFromRemoteCoordinators(mirrorName, remotePartitions)
                        .handle((res, ex) -> ex != null ? readFailureResponse(ex) : res.data());
        return localFuture.thenCombine(remoteFuture, MirrorCoordinatorSender::mergeReadResponses)
                .thenApply(data -> {
                    updateCache(mirrorName, data);
                    return data;
                });
    }

    /**
     * Writes mirror partition states to the coordinators hosting them, local or remote. Failures are reported as
     * error codes, never as exceptions: a failed request sets the top-level error, and its partitions are missing
     * from the response, as are partitions whose coordinator is not available. Callers should treat a requested
     * partition without a result as not written. The metadata of the accepted writes is installed in the cache before
     * the returned future completes, when it can be computed.
     */
    CompletableFuture<WriteMirrorStatesResponseData> writeStates(String mirrorName,
                                                                 Map<String, Set<MirrorStateWrite>> stateWrites) {
        Map<String, Set<MirrorStateWrite>> localWrites = new HashMap<>();
        Map<String, Set<MirrorStateWrite>> remoteWrites = new HashMap<>();
        stateWrites.forEach((topic, writes) -> writes.forEach(write ->
                (isLocalCoordinatorFor(mirrorName, metadataCache.getTopicId(topic), write.partition()) ? localWrites : remoteWrites)
                        .computeIfAbsent(topic, k -> new HashSet<>()).add(write)));

        CompletableFuture<WriteMirrorStatesResponseData> localFuture = localWrites.isEmpty()
                ? CompletableFuture.completedFuture(new WriteMirrorStatesResponseData())
                : writeStatesToLocalCoordinator(mirrorName, localWrites)
                        .handle((data, ex) -> ex != null ? writeFailureResponse(ex) : data);
        CompletableFuture<WriteMirrorStatesResponseData> remoteFuture = remoteWrites.isEmpty()
                ? CompletableFuture.completedFuture(new WriteMirrorStatesResponseData())
                : writeStatesToRemoteCoordinators(mirrorName, remoteWrites)
                        .handle((res, ex) -> ex != null ? writeFailureResponse(ex) : res.data());
        return localFuture.thenCombine(remoteFuture, MirrorCoordinatorSender::mergeWriteResponses)
                .thenApply(data -> {
                    updateCache(mirrorName, stateWrites, data);
                    return data;
                });
    }

    private static ReadMirrorStatesResponseData readFailureResponse(Throwable ex) {
        return new ReadMirrorStatesResponseData()
                .setErrorCode(Errors.COORDINATOR_NOT_AVAILABLE.code())
                .setErrorMessage(MirrorMetadataUtils.unwrapCompletionException(ex).getMessage());
    }

    private static WriteMirrorStatesResponseData writeFailureResponse(Throwable ex) {
        return new WriteMirrorStatesResponseData()
                .setErrorCode(Errors.COORDINATOR_NOT_AVAILABLE.code())
                .setErrorMessage(MirrorMetadataUtils.unwrapCompletionException(ex).getMessage());
    }

    private static ReadMirrorStatesResponseData mergeReadResponses(ReadMirrorStatesResponseData first,
                                                                   ReadMirrorStatesResponseData second) {
        return mergeInto(mergeInto(new ReadMirrorStatesResponseData(), first), second);
    }

    private static WriteMirrorStatesResponseData mergeWriteResponses(WriteMirrorStatesResponseData first,
                                                                     WriteMirrorStatesResponseData second) {
        return mergeInto(mergeInto(new WriteMirrorStatesResponseData(), first), second);
    }

    // A topic's partitions may span multiple coordinators or nodes, so responses are merged into each other rather
    // than replaced. The first error is kept, since the order in which the responses arrive is not meaningful.

    private static ReadMirrorStatesResponseData mergeInto(ReadMirrorStatesResponseData merged,
                                                          ReadMirrorStatesResponseData data) {
        for (var t : data.topics()) {
            var existing = merged.topics().find(t.topicName());
            if (existing == null) {
                merged.topics().add(t.duplicate());
            } else {
                t.partitions().forEach(p -> existing.partitions().add(p.duplicate()));
            }
        }
        if (data.errorCode() != Errors.NONE.code() && merged.errorCode() == Errors.NONE.code()) {
            merged.setErrorCode(data.errorCode()).setErrorMessage(data.errorMessage());
        }
        return merged;
    }

    private static WriteMirrorStatesResponseData mergeInto(WriteMirrorStatesResponseData merged,
                                                           WriteMirrorStatesResponseData data) {
        for (var t : data.topics()) {
            var existing = merged.topics().find(t.topicName());
            if (existing == null) {
                merged.topics().add(t.duplicate());
            } else {
                t.partitions().forEach(p -> existing.partitions().add(p.duplicate()));
            }
        }
        if (data.errorCode() != Errors.NONE.code() && merged.errorCode() == Errors.NONE.code()) {
            merged.setErrorCode(data.errorCode()).setErrorMessage(data.errorMessage());
        }
        return merged;
    }

    private static ReadMirrorOffsetsResponseData mergeInto(ReadMirrorOffsetsResponseData merged,
                                                           ReadMirrorOffsetsResponseData data) {
        for (var t : data.topics()) {
            var existing = merged.topics().find(t.topicName());
            if (existing == null) {
                merged.topics().add(t.duplicate());
            } else {
                t.partitions().forEach(p -> existing.partitions().add(p.duplicate()));
            }
        }
        if (data.errorCode() != Errors.NONE.code() && merged.errorCode() == Errors.NONE.code()) {
            merged.setErrorCode(data.errorCode()).setErrorMessage(data.errorMessage());
        }
        return merged;
    }

    /** Updates the local cache with the metadata read from a coordinator in the cache. */
    private void updateCache(String mirrorName, ReadMirrorStatesResponseData data) {
        data.topics().forEach(topic -> topic.partitions().forEach(partition -> {
            MirrorPartitionMetadata metadata = new MirrorPartitionMetadata.Builder()
                    .withState(MirrorPartitionState.fromValue(partition.state()))
                    .withStateEpoch(partition.stateEpoch())
                    .withLastMirror(new LastMirror(partition.lastMirrorOffset(), partition.lastMirrorEpoch()))
                    .withErrorMessage(Optional.ofNullable(partition.stateErrorMessage()))
                    .withRetryAttempt(partition.retryAttempt())
                    .withPreviousState(MirrorPartitionState.fromValue(partition.previousState()))
                    .build();
            mirrorCache.updateMetadata(
                    MirrorMetadataUtils.mirrorPartition(metadataCache, mirrorName, topic.topicName(), partition.partitionIndex()),
                    cached -> Optional.of(metadata));
        }));
    }

    /** Updates the local cache with the metadata written by the coordinator. */
    private void updateCache(String mirrorName, Map<String, Set<MirrorStateWrite>> stateWrites,
                             WriteMirrorStatesResponseData data) {
        stateWrites.forEach((topic, writes) -> writes.forEach(write -> {
            var result = MirrorMetadataUtils.findPartitionResult(data, topic, write.partition());
            if (result == null || result.errorCode() != Errors.NONE.code()) {
                return;
            }
            MirrorPartition mp = MirrorMetadataUtils.mirrorPartition(metadataCache, mirrorName, topic, write.partition());
            boolean updated = mirrorCache.updateMetadata(mp,
                    cached -> computeMetadataFromWriteResult(cached, write, result));
            if (!updated) {
                log.debug("Metadata of partition {}-{} not updated after its write at state epoch {}, accepted at state "
                        + "epoch {}: not computable from the cached metadata, or already superseded",
                        topic, write.partition(), write.stateEpoch(), result.stateEpoch());
            }
        }));
    }

    /**
     * Computes the partition metadata after a write accepted by the coordinator,
     * or returns empty if the cached metadata is not the one the write was based on.
     *
     * @param cached the cached metadata of the partition.
     * @param write  the accepted write.
     * @param result the write result of the partition.
     * @return the metadata after the write, or empty if it cannot be computed from the cached metadata.
     */
    private static Optional<MirrorPartitionMetadata> computeMetadataFromWriteResult(
            MirrorPartitionMetadata cached, MirrorStateWrite write, WriteMirrorStatesResponseData.PartitionResult result
    ) {
        if (cached.stateEpoch() != write.stateEpoch()) {
            return Optional.empty();
        }
        MirrorPartitionMetadata metadata = cached;
        int stateEpoch = cached.stateEpoch();
        if (write.state() != null && write.state() != MirrorPartitionState.UNKNOWN) {
            stateEpoch++;
            try {
                metadata = MirrorPartitionMetadata.applyStateTransition(metadata, write.state(), stateEpoch,
                        Optional.ofNullable(write.errorMessage()), write.resetRetries(), write.nonRetryable(),
                        Short.MAX_VALUE);
            } catch (IllegalStateException e) {
                // Not a valid transition from the cached metadata, so the coordinator applied it to other metadata
                return Optional.empty();
            }
        }
        LastMirror lastMirror = write.lastMirror();
        if (lastMirror != null && (lastMirror.epoch() != -1 || lastMirror.offset() != -1)) {
            stateEpoch++;
            metadata = new MirrorPartitionMetadata.Builder(metadata)
                    .withLastMirror(lastMirror)
                    .withStateEpoch(stateEpoch)
                    .build();
        }
        if (stateEpoch != result.stateEpoch()) {
            return Optional.empty();
        }
        return Optional.of(new MirrorPartitionMetadata.Builder(metadata)
                .withRetryAttempt(result.retryAttempt())
                .build());
    }

    /**
     * Logs a remote response that has no body of the expected type (e.g. the node disconnected or the request timed
     * out), and returns the exception that fails the request.
     */
    private RuntimeException unexpectedResponse(String operation, Node node, ClientResponse response) {
        log.warn("Unexpected response type from {} for {}: {}. disconnected={}, timedOut={}, versionMismatch={}, authException={}",
                node, operation, response.responseBody(), response.wasDisconnected(), response.wasTimedOut(),
                response.versionMismatch(), response.authenticationException());
        return new RuntimeException(operation + " " + node + " failed:"
                + " disconnected=" + response.wasDisconnected()
                + " timedOut=" + response.wasTimedOut());
    }

    // ===== READ OPERATIONS ==========================================================================================

    /**
     * Lists mirror names present in committed state on locally hosted coordinator shards.
     * Returns an empty set when no local coordinator reader is available.
     */
    CompletableFuture<Set<String>> readLocalMirrorNames() {
        return coordinatorReader
                .map(CoordinatorReader::readMirrorNames)
                .orElseGet(() -> CompletableFuture.completedFuture(Set.of()));
    }

    /**
     * Reads mirror partition states from the local coordinator via {@link CoordinatorReader}.
     * If a shard is still loading, the coordinator responds with {@link CoordinatorLoadInProgressException}
     * and the read returns empty data.
     */
    private CompletableFuture<ReadMirrorStatesResponse> readStatesFromLocalCoordinator(
            String mirrorName, Map<String, Set<Integer>> partitions) {
        return coordinatorReader.map(reader -> reader.readPartitionStates(mirrorName, partitions)
                .handle((res, ex) -> {
                    if (ex != null) {
                        Throwable cause = MirrorMetadataUtils.unwrapCompletionException(ex);
                        if (cause instanceof CoordinatorLoadInProgressException) {
                            log.debug("Failed to read local state for partitions {} (shard loading).", partitions);
                        } else {
                            log.warn("Failed to read local state for partitions {}. {}", partitions, cause.getMessage());
                        }
                        Errors error = Errors.forException(cause);
                        return new ReadMirrorStatesResponse(new ReadMirrorStatesResponseData().setErrorCode(error.code()).setErrorMessage(error.message()));
                    }

                    return new ReadMirrorStatesResponse(res);
                })).orElseGet(() -> CompletableFuture.failedFuture(new IllegalStateException("No local coordinator reader available")));
    }

    /**
     * Reads mirror partition states from remote coordinators, batching requests per coordinator node, and returns a
     * merged response after all nodes have replied. It does not change the cache, so that describing mirrors does not
     * cache partitions this broker does not lead: {@link #readStates} installs the states it reads.
     */
    CompletableFuture<ReadMirrorStatesResponse> readStatesFromRemoteCoordinators(
            String mirrorName, Map<String, Set<Integer>> partitions) {
        log.debug("Reading states from remote coordinator: {} {}", mirrorName, partitions);

        Map<Node, ReadMirrorStatesRequestData.TopicMetadataCollection> nodeToTopics = new HashMap<>();

        partitions.forEach((topic, parts) -> {
            parts.forEach(part -> {
                Node coordinatorNode = findCoordinatorNode(
                        MirrorMetadataUtils.mirrorPartition(metadataCache, mirrorName, topic, part));
                if (coordinatorNode.equals(Node.noNode())) {
                    log.warn("Coordinator is not available for partition {}-{}", topic, part);
                    return;
                }

                ReadMirrorStatesRequestData.TopicMetadataCollection topicColl =
                        nodeToTopics.computeIfAbsent(coordinatorNode, k -> new ReadMirrorStatesRequestData.TopicMetadataCollection());
                ReadMirrorStatesRequestData.TopicMetadata topicMeta = topicColl.find(topic);
                if (topicMeta == null) {
                    topicMeta = new ReadMirrorStatesRequestData.TopicMetadata().setTopicName(topic);
                    topicColl.add(topicMeta);
                }
                topicMeta.partitions().add(new ReadMirrorStatesRequestData.PartitionData().setPartitionIndex(part));
            });
        });

        if (nodeToTopics.isEmpty()) {
            return CompletableFuture.completedFuture(new ReadMirrorStatesResponse(new ReadMirrorStatesResponseData()));
        }

        ReadMirrorStatesResponseData merged = new ReadMirrorStatesResponseData();
        AtomicInteger remaining = new AtomicInteger(nodeToTopics.size());
        CompletableFuture<ReadMirrorStatesResponse> future = new CompletableFuture<>();

        nodeToTopics.forEach((node, topicDataList) -> {
            ReadMirrorStatesRequestData data = new ReadMirrorStatesRequestData().setMirrorName(mirrorName)
                    .setTopics(topicDataList);

            interBrokerSender.enqueue(new RequestAndCompletionHandler(
                    time.milliseconds(),
                    node,
                    new ReadMirrorStatesRequest.Builder(data, true),
                    response -> {
                        if (response.responseBody() instanceof ReadMirrorStatesResponse readMirrorStatesResponse) {
                            log.debug("Read states from remote coordinator completed: {}", response.responseBody());
                            ReadMirrorStatesResponseData responseData = readMirrorStatesResponse.data();
                            if (responseData.errorCode() != Errors.NONE.code()) {
                                log.error("Failed to read states from remote coordinator: {}-{}",
                                        responseData.errorCode(), responseData.errorMessage());
                            }
                            synchronized (merged) {
                                mergeInto(merged, responseData);
                            }
                        } else {
                            future.completeExceptionally(
                                    unexpectedResponse("Read states from remote coordinator", node, response));
                            return;
                        }

                        if (remaining.decrementAndGet() == 0) {
                            future.complete(new ReadMirrorStatesResponse(merged));
                        }
                    }
            ));
        });

        return future;
    }

    /** Reads mirror offsets from remote leaders, batching requests per leader node. */
    CompletableFuture<ReadMirrorOffsetsResponse> readOffsetsFromRemoteLeaders(
            String mirrorName, Map<String, Set<Integer>> partitions) {
        log.debug("Reading offsets from remote leaders: {} {}", mirrorName, partitions);

        ListenerName listenerName = brokerConfig.interBrokerListenerName();
        Map<Node, Map<String, List<Integer>>> nodeToTopicPartitions = new HashMap<>();

        partitions.forEach((topic, parts) -> {
            parts.forEach(part -> {
                Optional<Node> leaderOpt = metadataCache.getPartitionLeaderEndpoint(topic, part, listenerName);
                if (leaderOpt.isEmpty() || leaderOpt.get().equals(Node.noNode())) {
                    log.warn("Leader is not available for partition {}-{}", topic, part);
                    return;
                }

                nodeToTopicPartitions
                        .computeIfAbsent(leaderOpt.get(), k -> new HashMap<>())
                        .computeIfAbsent(topic, k -> new ArrayList<>())
                        .add(part);
            });
        });

        if (nodeToTopicPartitions.isEmpty()) {
            return CompletableFuture.completedFuture(new ReadMirrorOffsetsResponse(new ReadMirrorOffsetsResponseData()));
        }

        CompletableFuture<ReadMirrorOffsetsResponse> resultFuture = new CompletableFuture<>();
        ReadMirrorOffsetsResponseData merged = new ReadMirrorOffsetsResponseData();
        AtomicInteger remaining = new AtomicInteger(nodeToTopicPartitions.size());

        nodeToTopicPartitions.forEach((node, topicPartitionsMap) -> {
            ReadMirrorOffsetsRequestData data = new ReadMirrorOffsetsRequestData().setMirrorName(mirrorName);
            ReadMirrorOffsetsRequestData.TopicDataCollection topicDataList = new ReadMirrorOffsetsRequestData.TopicDataCollection();

            topicPartitionsMap.forEach((topic, partitionList) ->
                    topicDataList.add(new ReadMirrorOffsetsRequestData.TopicData()
                            .setTopicName(topic)
                            .setPartitions(partitionList)));

            data.setTopics(topicDataList);

            interBrokerSender.enqueue(new RequestAndCompletionHandler(
                    time.milliseconds(),
                    node,
                    new ReadMirrorOffsetsRequest.Builder(data, true),
                    response -> {
                        if (response.responseBody() instanceof ReadMirrorOffsetsResponse readOffsetsResponse) {
                            log.debug("Read offsets from remote leader node {} completed. {}", node, response.responseBody());
                            ReadMirrorOffsetsResponseData responseData = readOffsetsResponse.data();
                            if (responseData.errorCode() != Errors.NONE.code()) {
                                log.error("Failed to read offsets from remote leader node {}. {}: {}",
                                        node, responseData.errorCode(), responseData.errorMessage());
                            }
                            synchronized (merged) {
                                mergeInto(merged, responseData);
                            }
                        } else {
                            resultFuture.completeExceptionally(
                                    unexpectedResponse("Read offsets from remote leader", node, response));
                            return;
                        }

                        if (remaining.decrementAndGet() == 0) {
                            resultFuture.complete(new ReadMirrorOffsetsResponse(merged));
                        }
                    }
            ));
        });

        return resultFuture;
    }

    // ===== WRITE OPERATIONS =========================================================================================

    /** Writes mirror partition states to local coordinator, batching all writes. */
    private CompletableFuture<WriteMirrorStatesResponseData> writeStatesToLocalCoordinator(
            String mirrorName, Map<String, Set<MirrorStateWrite>> stateWrites) {
        log.debug("Writing states to local coordinator for mirror {}", mirrorName);

        if (coordinatorWriter.isEmpty()) {
            return CompletableFuture.completedFuture(new WriteMirrorStatesResponseData());
        }

        return coordinatorWriter.get().writePartitionStates(mirrorName, stateWrites);
    }

    /** Writes mirror partition states to remote coordinators, batching requests per coordinator node. */
    private CompletableFuture<WriteMirrorStatesResponse> writeStatesToRemoteCoordinators(
            String mirrorName, Map<String, Set<MirrorStateWrite>> topicMetadata) {
        log.debug("Writing states to remote coordinators for mirror {}. Topic metadata: {}.",
                mirrorName, topicMetadata);

        CompletableFuture<WriteMirrorStatesResponse> resultFuture = new CompletableFuture<>();

        Map<Node, WriteMirrorStatesRequestData.TopicMetadataCollection> nodeToTopics = new HashMap<>();

        topicMetadata.forEach((topic, metadata) -> {
            metadata.forEach(m -> {
                Node coordinatorNode = findCoordinatorNode(
                        MirrorMetadataUtils.mirrorPartition(metadataCache, mirrorName, topic, m.partition()));
                if (coordinatorNode.equals(Node.noNode())) {
                    log.error("Coordinator not available for partition {}-{}", topic, m.partition());
                    return;
                }

                var partitionData = new WriteMirrorStatesRequestData.PartitionData();
                partitionData.setState(m.state() == null ? MirrorPartitionState.UNKNOWN.value() : m.state().value());
                partitionData.setLeaderEpoch(m.leaderEpoch());
                partitionData.setStateEpoch(m.stateEpoch());
                LastMirror lm = m.lastMirror();
                partitionData.setLastMirrorEpoch(lm != null ? lm.epoch() : -1);
                partitionData.setLastMirrorOffset(lm != null ? lm.offset() : -1L);
                partitionData.setPartitionIndex(m.partition());
                partitionData.setErrorMessage(m.errorMessage());
                partitionData.setNonRetryable(m.nonRetryable());
                partitionData.setResetRetries(m.resetRetries());

                WriteMirrorStatesRequestData.TopicMetadataCollection topicColl =
                    nodeToTopics.computeIfAbsent(coordinatorNode, k -> new WriteMirrorStatesRequestData.TopicMetadataCollection());
                WriteMirrorStatesRequestData.TopicMetadata topicMeta = topicColl.find(topic);
                if (topicMeta == null) {
                    topicMeta = new WriteMirrorStatesRequestData.TopicMetadata().setTopicName(topic);
                    topicColl.add(topicMeta);
                }
                topicMeta.partitions().add(partitionData);
            });
        });

        if (nodeToTopics.isEmpty()) {
            resultFuture.complete(new WriteMirrorStatesResponse(new WriteMirrorStatesResponseData()));
            return resultFuture;
        }

        WriteMirrorStatesResponseData merged = new WriteMirrorStatesResponseData();
        AtomicInteger remaining = new AtomicInteger(nodeToTopics.size());

        nodeToTopics.forEach((node, topicDataList) -> {
            WriteMirrorStatesRequestData data = new WriteMirrorStatesRequestData().setMirrorName(mirrorName)
                    .setTopics(topicDataList);

            interBrokerSender.enqueue(new RequestAndCompletionHandler(
                time.milliseconds(),
                node,
                new WriteMirrorStatesRequest.Builder(data, true),
                response -> {
                    log.debug("Write states to remote coordinator completed: {}", response.responseBody());
                    if (response.responseBody() instanceof WriteMirrorStatesResponse writeMirrorStatesResponse) {
                        WriteMirrorStatesResponseData responseData = writeMirrorStatesResponse.data();
                        if (responseData.errorCode() != Errors.NONE.code()) {
                            log.error("Failed to write states to remote coordinator: {}-{}",
                                    responseData.errorCode(), responseData.errorMessage());
                        }
                        synchronized (merged) {
                            mergeInto(merged, responseData);
                        }
                    } else {
                        resultFuture.completeExceptionally(
                                unexpectedResponse("Write states to remote coordinator", node, response));
                        return;
                    }

                    if (remaining.decrementAndGet() == 0) {
                        resultFuture.complete(new WriteMirrorStatesResponse(merged));
                    }
                }
            ));
        });

        return resultFuture;
    }

    /**
     * Writes tombstones for the state of a deleted mirror held by the local coordinator shards. Shards hosted by other
     * brokers are cleaned up by those brokers, which also process the mirror deletion, and the source syncer writes
     * tombstones again for any state of a deleted mirror it finds later. Does nothing before the coordinator starts up.
     *
     * @param mirrorName the name of the deleted mirror.
     * @return a future completed once the tombstones are written.
     */
    CompletableFuture<Void> writeMirrorTombstones(String mirrorName) {
        if (coordinatorWriter.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        return coordinatorWriter.get().writeMirrorTombstones(mirrorName);
    }

    /**
     * A queue-based sender that handles asynchronous inter-broker
     * This is needed because RPC requests are not supported by the Admin API.
     */
    private static class MirrorInterBrokerSender extends InterBrokerSendThread {
        private final ConcurrentLinkedQueue<RequestAndCompletionHandler> queue = new ConcurrentLinkedQueue<>();

        MirrorInterBrokerSender(String name, KafkaClient networkClient, int requestTimeoutMs, Time time) {
            super(name, networkClient, requestTimeoutMs, time);
        }

        public void enqueue(RequestAndCompletionHandler requestAndCompletionHandler) {
            queue.offer(requestAndCompletionHandler);
            wakeup();
        }

        @Override
        public Collection<RequestAndCompletionHandler> generateRequests() {
            List<RequestAndCompletionHandler> requests = new ArrayList<>();
            RequestAndCompletionHandler request;
            while ((request = queue.poll()) != null) {
                requests.add(request);
            }
            return requests;
        }
    }
}
