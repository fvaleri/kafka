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

import kafka.server.mirror.MirrorSourceSyncer.SourcePartitionState;
import kafka.server.mirror.MirrorSourceSyncer.SourceTopicMetadata;

import org.apache.kafka.clients.admin.ClusterMirrorDescription;
import org.apache.kafka.clients.admin.ClusterMirrorListing;
import org.apache.kafka.common.LastMirror;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.message.ReadMirrorStatesResponseData;
import org.apache.kafka.common.message.WriteMirrorStatesResponseData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.utils.LogContext;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.coordinator.mirror.ClusterMirrorConfig;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.TopicImage;
import org.apache.kafka.metadata.MetadataCache;
import org.apache.kafka.server.mirror.MirrorPartition;
import org.apache.kafka.server.mirror.MirrorPartitionMetadata;
import org.apache.kafka.server.mirror.MirrorPartitionState;
import org.apache.kafka.server.util.KafkaScheduler;

import org.slf4j.Logger;

import java.util.Collection;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.stream.Collectors;

import static org.apache.kafka.common.internals.Topic.MIRROR_STATE_TOPIC_NAME;

/**
 * Static helpers working on cluster metadata, coordinator results and source cluster descriptions,
 * shared by the Cluster Mirroring components.
 */
public final class MirrorMetadataUtils {
    /** A leader epoch bump is needed when the source epoch comes within this distance of the destination epoch. */
    static final int LEADER_EPOCH_BUMP_THRESHOLD = 3;
    /** How far above the source epoch a bump moves the destination epoch. */
    private static final int LEADER_EPOCH_BUMP_INCREMENT = 10;
    /**
     * Fixed delay before retrying a failed coordinator or controller request. Failed partitions use the configurable
     * exponential backoff instead.
     */
    static final long RETRY_BACKOFF_MS = 1_000;

    private MirrorMetadataUtils() { }

    /**
     * Returns the log context of a Cluster Mirroring component, which prefixes its log lines with its name and the
     * broker id.
     *
     * @param component the component class.
     * @param nodeId    the broker id.
     */
    public static LogContext logContext(Class<?> component, int nodeId) {
        return new LogContext("[" + component.getSimpleName() + " brokerId=" + nodeId + "] ");
    }

    /**
     * Returns the mirror partition of a topic partition, with the topic id from the metadata cache.
     *
     * @param metadataCache the metadata cache.
     * @param mirrorName    the mirror name.
     * @param topic         the topic name.
     * @param partition     the partition index.
     */
    public static MirrorPartition mirrorPartition(MetadataCache metadataCache, String mirrorName, String topic,
                                                  int partition) {
        return new MirrorPartition(mirrorName, metadataCache.getTopicId(topic), partition);
    }

    /**
     * Returns the names of the configured cluster mirrors.
     *
     * @param image the metadata image.
     */
    public static Set<String> getConfiguredMirrors(MetadataImage image) {
        return image.configs().resourceData().keySet().stream()
                .filter(resource -> resource.type() == ConfigResource.Type.CLUSTER_MIRROR)
                .map(ConfigResource::name)
                .collect(Collectors.toSet());
    }

    /**
     * Returns the topics of a mirror whose desired state is one of the given states.
     *
     * @param image         the metadata image.
     * @param mirrorName    the mirror name.
     * @param includeStates the desired states to include.
     */
    public static Set<String> getMirrorTopics(MetadataImage image, String mirrorName,
                                              Set<MirrorPartitionState> includeStates) {
        return image.topics().topicsById().values().stream()
                .filter(topicImage -> mirrorName.equals(topicImage.mirrorName())
                        && includeStates.contains(MirrorPartitionState.fromValue(topicImage.desiredMirrorState())))
                .map(TopicImage::name)
                .collect(Collectors.toSet());
    }

    /**
     * Returns each topic of a mirror with all its partition indexes.
     *
     * @param image      the metadata image.
     * @param mirrorName the mirror name.
     */
    public static Map<String, Set<Integer>> getMirrorTopicPartitions(MetadataImage image, String mirrorName) {
        Map<String, Set<Integer>> result = new HashMap<>();
        image.topics().topicsById().values().forEach(topicImage -> {
            if (mirrorName.equals(topicImage.mirrorName())) {
                Set<Integer> partitions = new HashSet<>();
                for (int i = 0; i < topicImage.partitions().size(); i++) {
                    partitions.add(i);
                }
                result.put(topicImage.name(), partitions);
            }
        });
        return result;
    }

    /**
     * Returns the leader epoch of a partition, or -1 if the partition is not in the image.
     *
     * @param image the metadata image.
     * @param tp    the topic partition.
     */
    public static int getLeaderEpoch(MetadataImage image, TopicPartition tp) {
        TopicImage topicImage = image.topics().getTopic(tp.topic());
        if (topicImage == null) {
            return -1;
        }
        var partition = topicImage.partitions().get(tp.partition());
        return partition != null ? partition.leaderEpoch : -1;
    }

    /**
     * Returns the desired mirror state of a topic, or {@code UNKNOWN} if the topic is not in the image.
     *
     * @param image the metadata image.
     * @param topic the topic name.
     */
    public static MirrorPartitionState getDesiredMirrorState(MetadataImage image, String topic) {
        TopicImage topicImage = image.topics().getTopic(topic);
        return topicImage != null
                ? MirrorPartitionState.fromValue(topicImage.desiredMirrorState()) : MirrorPartitionState.UNKNOWN;
    }

    /**
     * Returns the source cluster id of a mirror, or {@code null} if not set.
     *
     * @param metadataCache the metadata cache.
     * @param mirrorName    the mirror name.
     */
    public static String getSourceClusterId(MetadataCache metadataCache, String mirrorName) {
        return (String) mirrorConfigProperties(metadataCache, mirrorName).get("source.cluster.id");
    }

    /**
     * Returns the source cluster bootstrap servers of a mirror, or {@code null} if not set.
     *
     * @param metadataCache the metadata cache.
     * @param mirrorName    the mirror name.
     */
    public static String getSourceClusterBootstrap(MetadataCache metadataCache, String mirrorName) {
        return Optional.ofNullable(mirrorConfigProperties(metadataCache, mirrorName).get("bootstrap.servers"))
                .map(Object::toString)
                .orElse(null);
    }

    private static Properties mirrorConfigProperties(MetadataCache metadataCache, String mirrorName) {
        return metadataCache.config(new ConfigResource(ConfigResource.Type.CLUSTER_MIRROR, mirrorName));
    }

    /**
     * Returns the mirror partitions led by the given broker, with their mirror name.
     *
     * @param image  the metadata image.
     * @param nodeId the broker id.
     */
    public static Map<TopicPartition, String> getMirrorPartitionsLedBy(MetadataImage image, int nodeId) {
        Map<TopicPartition, String> result = new HashMap<>();
        image.topics().topicsByName().values().forEach(topicImage -> {
            if (topicImage.mirrorName() != null) {
                getPartitionsLedBy(topicImage, nodeId).forEach(tp -> result.put(tp, topicImage.mirrorName()));
            }
        });
        return result;
    }

    /**
     * Returns the partitions of a topic led by the given broker.
     *
     * @param topicImage the topic image.
     * @param nodeId     the broker id.
     */
    public static Set<TopicPartition> getPartitionsLedBy(TopicImage topicImage, int nodeId) {
        Set<TopicPartition> result = new HashSet<>();
        topicImage.partitions().forEach((partitionId, partition) -> {
            if (partition.leader == nodeId) {
                result.add(new TopicPartition(topicImage.name(), partitionId));
            }
        });
        return result;
    }

    /**
     * Returns whether the given broker syncs the mirror from its source cluster: the leader of the mirror's
     * {@code __mirror_state} partition does.
     *
     * @param image                   the metadata image.
     * @param mirrorName              the mirror name.
     * @param stateTopicNumPartitions the number of {@code __mirror_state} partitions.
     * @param nodeId                  the broker id.
     */
    public static boolean isMirrorSyncLeader(MetadataImage image, String mirrorName, int stateTopicNumPartitions,
                                             int nodeId) {
        TopicImage stateTopic = image.topics().getTopic(MIRROR_STATE_TOPIC_NAME);
        if (stateTopic == null) {
            return false;
        }
        int partition = Utils.abs(mirrorName.hashCode()) % stateTopicNumPartitions;
        return stateTopic.partitions().get(partition).leader == nodeId;
    }

    /**
     * Computes the leader epoch to bump each mirror partition to. A partition needs a bump when its source leader epoch
     * comes within {@link #LEADER_EPOCH_BUMP_THRESHOLD} of its destination leader epoch.
     *
     * @param image               the metadata image.
     * @param mirrorName          the mirror name.
     * @param sourceTopicMetadata the source topic metadata.
     * @param topicPartitions     the partitions to consider, or empty for all mirroring partitions of the mirror.
     * @return the target leader epoch of each partition that needs a bump.
     */
    @SuppressWarnings("NPathComplexity")
    public static Map<TopicPartition, Integer> computeEpochBumpTargets(MetadataImage image,
                                                                       String mirrorName,
                                                                       List<SourceTopicMetadata> sourceTopicMetadata,
                                                                       Set<TopicPartition> topicPartitions) {
        Set<String> mirrorTopics = topicPartitions.isEmpty()
                ? getMirrorTopics(image, mirrorName, EnumSet.of(MirrorPartitionState.MIRRORING))
                : Set.of();
        Map<TopicPartition, Integer> targets = new HashMap<>();
        for (SourceTopicMetadata ts : sourceTopicMetadata) {
            if (!ts.exists()) {
                continue;
            }
            if (!mirrorTopics.isEmpty() && !mirrorTopics.contains(ts.topic())) {
                continue;
            }
            for (SourcePartitionState ps : ts.partitions()) {
                TopicPartition tp = ps.topicPartition();
                if (!topicPartitions.isEmpty() && !topicPartitions.contains(tp)) {
                    continue;
                }
                if (ps.leaderEpoch().isEmpty()) {
                    continue;
                }
                int dle = getLeaderEpoch(image, tp);
                if (dle == -1) {
                    continue;
                }
                int sle = ps.leaderEpoch().get();
                if (sle > dle - LEADER_EPOCH_BUMP_THRESHOLD) {
                    targets.put(tp, Math.addExact(sle, LEADER_EPOCH_BUMP_INCREMENT));
                }
            }
        }
        return targets;
    }

    /**
     * Returns the source mirror that already mirrors the topic from this cluster, which would create a mirror loop.
     *
     * @param clusterId     the id of this cluster.
     * @param topic         the topic about to be mirrored.
     * @param sourceMirrors the mirrors configured on the source cluster.
     * @return the name of the looping source mirror, or empty if there is no loop.
     */
    public static Optional<String> findLoopingSourceMirror(String clusterId, String topic,
                                                           Collection<ClusterMirrorListing> sourceMirrors) {
        return sourceMirrors.stream()
                .filter(sm -> clusterId.equals(sm.sourceClusterId()) && sm.topicNames().contains(topic))
                .map(ClusterMirrorListing::mirrorName)
                .findFirst();
    }

    /**
     * Checks that every source mirror mirroring from this cluster has stopped the partition, so that replication does
     * not start while the reverse direction is still active.
     *
     * @param clusterId         the id of this cluster.
     * @param sourceDescription the source cluster's description of its mirrors.
     * @param sourceMirrors     the mirrors configured on the source cluster.
     * @param tp                the partition about to be mirrored.
     * @throws IllegalStateException if a source mirror has not stopped the partition.
     */
    public static void checkReverseMirrorsStopped(String clusterId,
                                                  Map<String, ClusterMirrorDescription> sourceDescription,
                                                  Collection<ClusterMirrorListing> sourceMirrors,
                                                  TopicPartition tp) {
        List<String> reverseMirrors = sourceMirrors.stream()
                .filter(sm -> sm.sourceClusterId().equals(clusterId))
                .map(ClusterMirrorListing::mirrorName)
                .toList();
        for (String mirrorName : reverseMirrors) {
            ClusterMirrorDescription desc = sourceDescription.get(mirrorName);
            if (desc == null) {
                continue;
            }
            Set<ClusterMirrorDescription.LeaderStateDescription> leaderStates = desc.leaderStates().get(tp.topic());
            if (leaderStates == null) {
                continue;
            }
            boolean notStopped = leaderStates.stream()
                    .anyMatch(lsd -> lsd.topicPartition().equals(tp)
                            && !MirrorPartitionState.STOPPED.name().equals(lsd.state()));
            if (notStopped) {
                throw new IllegalStateException("Source mirror(s) " + reverseMirrors
                        + " mirroring from this cluster (" + clusterId + ") have not stopped for partition " + tp);
            }
        }
    }

    /**
     * Builds the partition metadata returned by the coordinator for a read.
     *
     * @param result the read result of a partition.
     */
    public static MirrorPartitionMetadata toPartitionMetadata(ReadMirrorStatesResponseData.PartitionResult result) {
        return new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.fromValue(result.state()))
                .withStateEpoch(result.stateEpoch())
                .withLastMirror(new LastMirror(result.lastMirrorOffset(), result.lastMirrorEpoch()))
                .withErrorMessage(Optional.ofNullable(result.stateErrorMessage()))
                .withRetryAttempt(result.retryAttempt())
                .withPreviousState(MirrorPartitionState.fromValue(result.previousState()))
                .build();
    }

    /**
     * Builds the partition metadata returned by the coordinator for an accepted write.
     *
     * @param result the write result of a partition.
     */
    public static MirrorPartitionMetadata toPartitionMetadata(WriteMirrorStatesResponseData.PartitionResult result) {
        return new MirrorPartitionMetadata.Builder()
                .withState(MirrorPartitionState.fromValue(result.state()))
                .withStateEpoch(result.stateEpoch())
                .withLastMirror(new LastMirror(result.lastMirrorOffset(), result.lastMirrorEpoch()))
                .withErrorMessage(Optional.ofNullable(result.stateErrorMessage()))
                .withRetryAttempt(result.retryAttempt())
                .withPreviousState(MirrorPartitionState.fromValue(result.previousState()))
                .build();
    }

    /**
     * Returns the parsed config of a mirror.
     *
     * @param metadataCache the metadata cache.
     * @param mirrorName    the mirror name.
     */
    public static ClusterMirrorConfig getMirrorConfig(MetadataCache metadataCache, String mirrorName) {
        return ClusterMirrorConfig.fromProperties(mirrorConfigProperties(metadataCache, mirrorName));
    }

    /**
     * Returns the result of a partition in a read response, or {@code null} if the partition has no result.
     *
     * @param data      the read response.
     * @param topic     the topic name.
     * @param partition the partition index.
     */
    public static ReadMirrorStatesResponseData.PartitionResult findPartitionResult(ReadMirrorStatesResponseData data,
                                                                                   String topic, int partition) {
        var topicResult = data.topics().find(topic);
        return topicResult != null ? topicResult.partitions().find(partition) : null;
    }

    /**
     * Returns the result of a partition in a write response, or {@code null} if the partition has no result.
     *
     * @param data      the write response.
     * @param topic     the topic name.
     * @param partition the partition index.
     */
    public static WriteMirrorStatesResponseData.PartitionResult findPartitionResult(WriteMirrorStatesResponseData data,
                                                                                    String topic, int partition) {
        var topicResult = data.topics().find(topic);
        return topicResult != null ? topicResult.partitions().find(partition) : null;
    }

    /**
     * Returns the error of a partition write: the partition's error if it has a result, otherwise the top-level error,
     * or {@link Errors#COORDINATOR_NOT_AVAILABLE} if there is none.
     *
     * @param data   the write response.
     * @param result the partition's result, or {@code null} if it has none.
     */
    public static Errors getWriteError(WriteMirrorStatesResponseData data,
                                       WriteMirrorStatesResponseData.PartitionResult result) {
        if (result != null) {
            return Errors.forCode(result.errorCode());
        }
        return data.errorCode() != Errors.NONE.code() ? Errors.forCode(data.errorCode()) : Errors.COORDINATOR_NOT_AVAILABLE;
    }

    /**
     * Returns the cause of a {@link CompletionException}, or the given exception otherwise.
     *
     * @param ex the exception.
     */
    public static Throwable unwrapCompletionException(Throwable ex) {
        return ex instanceof CompletionException && ex.getCause() != null ? ex.getCause() : ex;
    }

    /**
     * Schedules a retry of a failed operation, logging the reason.
     *
     * @param scheduler the scheduler running the retry.
     * @param log       the logger of the component retrying.
     * @param name      the name of the operation, which also names the scheduled task.
     * @param task      the retry.
     * @param delayMs   the delay before the retry.
     * @param reason    why the operation is retried.
     */
    public static void scheduleRetry(KafkaScheduler scheduler, Logger log, String name, Runnable task, long delayMs,
                                     String reason) {
        log.warn("Scheduling retry for {} in {} ms. Reason: {}", name, delayMs, reason);
        scheduler.scheduleOnce("retry-" + name, task, delayMs);
    }
}
