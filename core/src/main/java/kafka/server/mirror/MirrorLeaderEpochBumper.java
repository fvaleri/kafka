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

import kafka.server.mirror.MirrorSourceSyncer.SourceTopicMetadata;

import org.apache.kafka.clients.ClientResponse;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.message.BumpLeaderEpochsRequestData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.BumpLeaderEpochsRequest;
import org.apache.kafka.common.requests.BumpLeaderEpochsResponse;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.server.common.ControllerRequestCompletionHandler;
import org.apache.kafka.server.common.NodeToControllerChannelManager;
import org.apache.kafka.server.util.KafkaScheduler;

import org.slf4j.Logger;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static kafka.server.mirror.MirrorMetadataUtils.RETRY_BACKOFF_MS;

/**
 * Bumps the leader epochs of mirror partitions through the controller.
 *
 * <p>The destination cluster does not bump the leader epoch while mirroring, so mirrored batches keep their source
 * leader epoch, which may differ from the local one. KIP-1279 therefore enforces the leader epoch invariant
 * {@code DLE >= SLE}: the destination leader epoch is always greater than or equal to the source leader epoch.
 * If the source leader epoch were higher, two issues would arise:
 * <ul>
 *   <li>followers would reject the mirrored batches at append time (KAFKA-18723);</li>
 *   <li>consumers would get stuck at initialization time, because they would be unable to refresh metadata.</li>
 * </ul>
 *
 * <p>The invariant is maintained by bumping the destination leader epoch:
 * <ul>
 *   <li>reactively, when a fetched batch carries a source leader epoch above the destination one: the fetcher throws
 *       {@code MirrorLeaderEpochExceededException} and the partition enters {@code EPOCH_FENCING};</li>
 *   <li>proactively, when the source leader epoch comes within a threshold of the destination one, from the fetcher
 *       or from the periodic source metadata sync.</li>
 * </ul>
 * The targets are computed by {@link MirrorMetadataUtils#computeEpochBumpTargets}: a bump sets the destination leader
 * epoch to the source one plus 10, with a threshold of 3, which leaves a window of 7 source leader elections before
 * the next bump. Stopping a partition also bumps its leader epoch past the last mirrored epoch.
 *
 * <p>A bump is complete once the metadata image reaches the requested epochs, not when the controller responds, so
 * pending bumps are re-evaluated on every metadata update through {@link #maybeCompletePendingBumps}. Requests that
 * fail with a retriable error are sent again after a backoff.
 */
class MirrorLeaderEpochBumper {
    private final Logger log;
    private final NodeToControllerChannelManager controllerClient;
    private final Supplier<MetadataImage> metadataImageSupplier;
    private final KafkaScheduler scheduler;

    /** Leader epoch bumps waiting for the metadata image to reach their epochs. */
    private final Set<PendingLeaderEpochBump> pendingLeaderEpochBumps = ConcurrentHashMap.newKeySet();

    MirrorLeaderEpochBumper(int nodeId,
                            NodeToControllerChannelManager controllerClient,
                            Supplier<MetadataImage> metadataImageSupplier,
                            KafkaScheduler scheduler) {
        this.log = MirrorMetadataUtils.logContext(MirrorLeaderEpochBumper.class, nodeId)
                .logger(MirrorLeaderEpochBumper.class);
        this.controllerClient = controllerClient;
        this.metadataImageSupplier = metadataImageSupplier;
        this.scheduler = scheduler;
    }

    /** Completes every pending bump, so that no caller waits on a closed bumper. */
    void close() {
        pendingLeaderEpochBumps.forEach(bump -> bump.future().complete(null));
        pendingLeaderEpochBumps.clear();
    }

    /** Sends a bump leader epoch request for the given source topic states and target partitions. */
    CompletableFuture<Void> maybeBumpLeaderEpochs(String mirrorName,
                                                  List<SourceTopicMetadata> sourceTopicMetadata,
                                                  Set<TopicPartition> topicPartitions) {
        Map<TopicPartition, Integer> targets = MirrorMetadataUtils.computeEpochBumpTargets(
                metadataImageSupplier.get(), mirrorName, sourceTopicMetadata, topicPartitions);
        if (!targets.isEmpty()) {
            log.info("Bumping leader epoch for partitions {}", targets);
        }
        return bump(targets)
                .whenComplete((v, ex) -> {
                    if (ex != null) log.warn("Failed to bump leader epoch for mirror {}", mirrorName, ex);
                });
    }

    /**
     * Records a leader epoch bump as pending and sends it, skipping partitions that already have a bump
     * in flight with an equal or higher target epoch.
     *
     * @param partitionMinEpochs the minimum leader epoch each partition must reach.
     * @return a future completed once every partition reaches its epoch, or exceptionally if the bump fails.
     */
    CompletableFuture<Void> bump(Map<TopicPartition, Integer> partitionMinEpochs) {
        if (partitionMinEpochs.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }

        // Filter out partitions that already have an inflight bump with an equal or higher target epoch
        Map<TopicPartition, Integer> filteredPartitions = new HashMap<>(partitionMinEpochs);
        for (PendingLeaderEpochBump pending : pendingLeaderEpochBumps) {
            if (pending.future().isDone()) {
                continue;
            }
            filteredPartitions.entrySet().removeIf(entry -> {
                Integer inflightEpoch = pending.partitionToEpoch().get(entry.getKey());
                return inflightEpoch != null && inflightEpoch >= entry.getValue();
            });
        }

        if (filteredPartitions.isEmpty()) {
            log.debug("All partitions in {} already have inflight bump leader epoch requests, skipping", partitionMinEpochs.keySet());
            return CompletableFuture.completedFuture(null);
        }

        if (filteredPartitions.size() < partitionMinEpochs.size()) {
            log.debug("Filtered out {} partitions with inflight bump leader epoch requests, sending for {}",
                    partitionMinEpochs.size() - filteredPartitions.size(), filteredPartitions.keySet());
        }

        CompletableFuture<Void> future = new CompletableFuture<>();
        pendingLeaderEpochBumps.add(new PendingLeaderEpochBump(future, new ConcurrentHashMap<>(filteredPartitions)));
        maybeCompletePendingBumps();

        sendBumpLeaderEpochsRequest(filteredPartitions, future);
        return future;
    }

    /** Completes the pending bumps whose partitions all reached their epochs in the current metadata image. */
    void maybeCompletePendingBumps() {
        MetadataImage image = metadataImageSupplier.get();
        pendingLeaderEpochBumps.removeIf(bump -> {
            Set<TopicPartition> pendingPartitions = bump.partitionToEpoch().entrySet().stream().filter(entry -> {
                TopicPartition tp = entry.getKey();
                int expectedEpoch = entry.getValue();
                var topicImage = image.topics().getTopic(tp.topic());
                if (topicImage == null) return false;
                var partitionReg = topicImage.partitions().get(tp.partition());
                if (partitionReg == null) return false;
                return partitionReg.leaderEpoch < expectedEpoch;
            }).map(Map.Entry::getKey).collect(Collectors.toSet());
            if (pendingPartitions.isEmpty()) {
                bump.future().complete(null);
                return true;
            } else {
                log.info("Bump leader epoch is pending for partitions: {}, all: {}",
                        pendingPartitions, bump.partitionToEpoch().keySet());
                return false;
            }
        });
    }

    /**
     * Stops waiting for the given partitions (e.g. leadership lost or mirror deleted), completing the bumps that
     * have no partition left.
     */
    void removePartitions(Set<TopicPartition> partitionsToRemove) {
        pendingLeaderEpochBumps.removeIf(bump -> {
            bump.partitionToEpoch().keySet().removeAll(partitionsToRemove);
            if (bump.partitionToEpoch().isEmpty()) {
                bump.future().complete(null);
                return true;
            }
            return false;
        });
    }

    @SuppressWarnings("NPathComplexity")
    private void sendBumpLeaderEpochsRequest(Map<TopicPartition, Integer> partitionMinEpochs, CompletableFuture<Void> future) {
        if (future.isDone()) {
            return;
        }

        log.info("Sending bump leader epoch request: {}", partitionMinEpochs);

        BumpLeaderEpochsRequestData.TopicStateCollection topicStates = new BumpLeaderEpochsRequestData.TopicStateCollection();
        partitionMinEpochs.forEach((tp, minEpoch) -> {
            BumpLeaderEpochsRequestData.TopicState topicState = topicStates.find(tp.topic());
            if (topicState == null) {
                topicState = new BumpLeaderEpochsRequestData.TopicState().setTopicName(tp.topic());
                topicStates.add(topicState);
            }
            topicState.partitions().add(new BumpLeaderEpochsRequestData.LeaderEpochState()
                    .setMinLeaderEpoch(minEpoch).setPartitionIndex(tp.partition()));
        });

        controllerClient.sendRequest(new BumpLeaderEpochsRequest.Builder(
                new BumpLeaderEpochsRequestData().setTopics(topicStates),
                true
        ), new ControllerRequestCompletionHandler() {
            @Override
            public void onComplete(ClientResponse response) {
                if (future.isDone()) {
                    return;
                }
                if (response.versionMismatch() != null) {
                    failEpochBump(future, response.versionMismatch());
                    return;
                }
                if (response.authenticationException() != null) {
                    failEpochBump(future, response.authenticationException());
                    return;
                }
                if (response.wasDisconnected()) {
                    retryBumpRequest(partitionMinEpochs, future, "Bump leader epoch request was disconnected");
                    return;
                }
                BumpLeaderEpochsResponse bumpResponse = (BumpLeaderEpochsResponse) response.responseBody();
                Errors topLevelError = Errors.forCode(bumpResponse.data().errorCode());
                if (topLevelError != Errors.NONE) {
                    if (topLevelError.exception() instanceof RetriableException) {
                        retryBumpRequest(partitionMinEpochs, future, "Bump leader epoch response has top-level error: " + topLevelError);
                        return;
                    } else {
                        failEpochBump(future, topLevelError.exception());
                        return;
                    }
                }

                Map<TopicPartition, Integer> retriableFailures = new HashMap<>();
                Set<TopicPartition> nonRetriableFailures = new HashSet<>();
                Set<TopicPartition> successfulPartitions = new HashSet<>();

                bumpResponse.data().topics().forEach(topic ->
                        topic.partitions().forEach(partition -> {
                            Errors partitionError = Errors.forCode(partition.errorCode());
                            TopicPartition tp = new TopicPartition(topic.topicName(), partition.partitionIndex());
                            if (partitionError != Errors.NONE) {
                                log.warn("Bump leader epoch partition-level error for {}: {}", tp, partitionError);
                                Integer minEpoch = partitionMinEpochs.get(tp);
                                if (minEpoch != null) {
                                    if (partitionError.exception() instanceof RetriableException) {
                                        retriableFailures.put(tp, minEpoch);
                                    } else {
                                        nonRetriableFailures.add(tp);
                                    }
                                }
                            } else {
                                successfulPartitions.add(tp);
                            }
                        }));

                if (!nonRetriableFailures.isEmpty()) {
                    log.error("Bump leader epoch response has non-retriable errors for partitions: {}", nonRetriableFailures);
                    removePartitions(nonRetriableFailures);
                }

                if (!retriableFailures.isEmpty()) {
                    retryBumpRequest(retriableFailures, future, "Bump leader epoch response has partition-level errors");
                }

                if (!successfulPartitions.isEmpty()) {
                    log.info("Bump leader epoch response success for partitions: {}", successfulPartitions);
                    maybeCompletePendingBumps();
                }
            }

            @Override
            public void onTimeout() {
                if (future.isDone()) {
                    return;
                }
                retryBumpRequest(partitionMinEpochs, future, "Bump leader epoch timeout");
            }
        });
    }

    private void failEpochBump(CompletableFuture<Void> future, Exception fatalError) {
        if (fatalError != null) {
            log.error("Bump leader epoch request failed", fatalError);
            future.completeExceptionally(fatalError);
            pendingLeaderEpochBumps.removeIf(bump -> bump.future() == future);
        }
    }

    /** Sends a bump leader epoch request again after a backoff. */
    private void retryBumpRequest(Map<TopicPartition, Integer> partitionMinEpochs, CompletableFuture<Void> future, String reason) {
        MirrorMetadataUtils.scheduleRetry(scheduler, log, "bump-leader-epoch-" + partitionMinEpochs.keySet(),
                () -> sendBumpLeaderEpochsRequest(partitionMinEpochs, future), RETRY_BACKOFF_MS, reason);
    }

    /**
     * A leader epoch bump waiting for the metadata image to reach the requested epochs.
     *
     * @param future           completed once every partition reaches its epoch, or exceptionally if the bump fails.
     * @param partitionToEpoch the minimum leader epoch each partition must reach.
     */
    record PendingLeaderEpochBump(CompletableFuture<Void> future, Map<TopicPartition, Integer> partitionToEpoch) { }
}
