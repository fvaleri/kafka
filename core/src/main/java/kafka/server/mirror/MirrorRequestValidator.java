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

import org.apache.kafka.common.message.DeleteClusterMirrorRequestData;
import org.apache.kafka.common.message.PauseMirrorTopicsRequestData;
import org.apache.kafka.common.message.ReadMirrorStatesResponseData;
import org.apache.kafka.common.message.ResumeMirrorTopicsRequestData;
import org.apache.kafka.common.message.StartMirrorTopicsRequestData;
import org.apache.kafka.common.message.StopMirrorTopicsRequestData;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.image.TopicImage;
import org.apache.kafka.server.mirror.MirrorPartitionFSM;
import org.apache.kafka.server.mirror.MirrorPartitionState;

import org.slf4j.Logger;

import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiPredicate;
import java.util.function.LongConsumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.kafka.common.internals.Topic.MIRROR_STATE_TOPIC_NAME;

/**
 * Validates mirror admin requests on the broker, before {@code KafkaApis} forwards them to the controller: each topic
 * must have an allowed desired state in the metadata image, and each partition an allowed coordinator state.
 */
class MirrorRequestValidator {
    private final Logger log;
    private final Supplier<MetadataImage> metadataImageSupplier;
    private final MirrorCoordinatorSender coordSender;

    MirrorRequestValidator(int nodeId,
                           Supplier<MetadataImage> metadataImageSupplier,
                           MirrorCoordinatorSender coordSender) {
        this.log = MirrorMetadataUtils.logContext(MirrorRequestValidator.class, nodeId)
                .logger(MirrorRequestValidator.class);
        this.metadataImageSupplier = metadataImageSupplier;
        this.coordSender = coordSender;
    }

    /** Checks that every partition of the mirror's topics is stopped. */
    CompletableFuture<Optional<Errors>> validateDeleteClusterMirror(DeleteClusterMirrorRequestData data) {
        Set<String> topics = MirrorMetadataUtils.getMirrorTopics(metadataImageSupplier.get(), data.mirrorName(),
                EnumSet.of(MirrorPartitionState.MIRRORING, MirrorPartitionState.PAUSED, MirrorPartitionState.STOPPED));
        // Deletion is not a partition transition, so it is checked against an explicit state set
        return validateRequestPreconditions(data.mirrorName(), topics,
                Set.of(MirrorPartitionState.STOPPED),
                PartitionStatePrecondition.inStates(Set.of(MirrorPartitionState.STOPPED)),
                false, "delete", data::setStateOffset);
    }

    /** Checks that each partition can start mirroring. */
    CompletableFuture<Optional<Errors>> validateStartMirrorTopics(StartMirrorTopicsRequestData data) {
        Set<String> topics = data.topics().stream()
                .map(StartMirrorTopicsRequestData.TopicMetadata::topicName).collect(Collectors.toSet());
        return validateRequestPreconditions(data.mirrorName(), topics,
                Set.of(MirrorPartitionState.STOPPED, MirrorPartitionState.UNKNOWN),
                PartitionStatePrecondition.canTransitionTo(MirrorPartitionState.LOG_ALIGNMENT, false),
                true, "start", data::setStateOffset);
    }

    /** Checks that each partition can be stopped. */
    CompletableFuture<Optional<Errors>> validateStopMirrorTopics(StopMirrorTopicsRequestData data) {
        Set<String> topics = data.topics().stream()
                .map(StopMirrorTopicsRequestData.TopicMetadata::topicName).collect(Collectors.toSet());
        return validateRequestPreconditions(data.mirrorName(), topics,
                Set.of(MirrorPartitionState.MIRRORING, MirrorPartitionState.PAUSED),
                PartitionStatePrecondition.canTransitionTo(MirrorPartitionState.STOPPING, true)
                        .or(PartitionStatePrecondition.canTransitionTo(MirrorPartitionState.STOPPED, true)),
                false, "stop", data::setStateOffset);
    }

    /** Checks that each partition can be paused. */
    CompletableFuture<Optional<Errors>> validatePauseMirrorTopics(PauseMirrorTopicsRequestData data) {
        Set<String> topics = data.topics().stream()
                .map(PauseMirrorTopicsRequestData.TopicMetadata::topicName).collect(Collectors.toSet());
        return validateRequestPreconditions(data.mirrorName(), topics,
                Set.of(MirrorPartitionState.MIRRORING),
                PartitionStatePrecondition.canTransitionTo(MirrorPartitionState.PAUSING, false),
                false, "pause", data::setStateOffset);
    }

    /** Checks that each partition is paused. */
    CompletableFuture<Optional<Errors>> validateResumeMirrorTopics(ResumeMirrorTopicsRequestData data) {
        Set<String> topics = data.topics().stream()
                .map(ResumeMirrorTopicsRequestData.TopicMetadata::topicName).collect(Collectors.toSet());
        // The state machine also allows automatic transitions to MIRRORING (e.g. from LOG_ALIGNMENT),
        // so resume is checked against an explicit state set
        return validateRequestPreconditions(data.mirrorName(), topics,
                Set.of(MirrorPartitionState.PAUSED), PartitionStatePrecondition.inStates(Set.of(MirrorPartitionState.PAUSED)),
                false, "resume", data::setStateOffset);
    }

    /**
     * Validates an admin request on the broker, before it is forwarded to the controller, in two steps:
     * <ol>
     *   <li>Each topic must exist (unless {@code allowMissingTopics}) and have a desired state in
     *       {@code allowedTopicDesiredStates}, according to the metadata image.</li>
     *   <li>Each partition's current state, read from its coordinator, must pass {@code partitionStateCheck}.</li>
     * </ol>
     * The metadata offset of the validation is passed to {@code stateOffsetSetter}, so that the controller can reject
     * the request if a mirror state changed after that offset (optimistic locking).
     *
     * <p>Example: stopping a topic whose desired state is {@code MIRRORING} passes step 1. If a partition is
     * {@code FAILED} with previous state {@code MIRRORING}, it passes step 2, since the state machine allows
     * {@code FAILED -> STOPPING}. If it is {@code EPOCH_FENCING} instead, the request fails with
     * {@code INVALID_CLUSTER_MIRROR_STATE}.
     *
     * @return the first error found, or empty if the request can be forwarded.
     */
    private CompletableFuture<Optional<Errors>> validateRequestPreconditions(
            String mirrorName,
            Set<String> topicNames,
            Set<MirrorPartitionState> allowedTopicDesiredStates,
            PartitionStatePrecondition partitionStateCheck,
            boolean allowMissingTopics,
            String operation,
            LongConsumer stateOffsetSetter) {
        MetadataImage currentImage = metadataImageSupplier.get();
        long validationOffset = currentImage.offset();
        Map<String, Set<Integer>> partitions = new HashMap<>();

        Optional<Errors> metadataError = checkTopicsAndCollectPartitions(
                mirrorName, topicNames, allowedTopicDesiredStates, allowMissingTopics, currentImage, partitions);
        CompletableFuture<Optional<Errors>> validation = metadataError.isPresent() || partitions.isEmpty()
                ? CompletableFuture.completedFuture(metadataError)
                : coordSender.readStates(mirrorName, partitions)
                .thenApply(data -> checkPartitionStates(data, partitionStateCheck));
        return validation.handle((error, ex) -> {
            if (ex != null) {
                log.error("Failed to validate {} mirror states", operation, ex);
                return Optional.of(Errors.forException(ex));
            }
            stateOffsetSetter.accept(validationOffset);
            return error;
        });
    }

    /**
     * Checks topics against the metadata image (desired state, topic existence)
     * and collects their partitions for coordinator reads.
     */
    private Optional<Errors> checkTopicsAndCollectPartitions(
            String mirrorName,
            Set<String> topicNames,
            Set<MirrorPartitionState> allowedTopicDesiredStates,
            boolean allowMissingTopics,
            MetadataImage currentImage,
            Map<String, Set<Integer>> partitions) {
        Set<Byte> allowedTopicDesiredStateValues = allowedTopicDesiredStates.stream()
                .map(MirrorPartitionState::value).collect(Collectors.toSet());

        for (String topic : topicNames) {
            TopicImage topicImage = currentImage.topics().getTopic(topic);
            if (topicImage == null) {
                if (!allowMissingTopics) {
                    log.error("Topic {} not found in metadata image", topic);
                    return Optional.of(Errors.INVALID_CLUSTER_MIRROR_STATE);
                }
                continue;
            }
            if (!allowedTopicDesiredStateValues.contains(topicImage.desiredMirrorState())) {
                log.error("Topic {} desired state is {}, expected one of {}",
                        topic, MirrorPartitionState.fromValue(topicImage.desiredMirrorState()), allowedTopicDesiredStates);
                return Optional.of(Errors.INVALID_CLUSTER_MIRROR_STATE);
            }
            for (int i = 0; i < topicImage.partitions().size(); i++) {
                if (coordSender.isLocalCoordinatorFor(mirrorName, topicImage.id(), i)
                        || metadataImageSupplier.get().topics().getTopic(MIRROR_STATE_TOPIC_NAME) != null) {
                    partitions.computeIfAbsent(topic, k -> new HashSet<>()).add(i);
                } else {
                    log.info("Topic {} is not created completely. Mirror state is UNKNOWN, passing validation.",
                            MIRROR_STATE_TOPIC_NAME);
                }
            }
        }
        return Optional.empty();
    }

    /** Checks the coordinator state of each read partition against the precondition. */
    private Optional<Errors> checkPartitionStates(
            ReadMirrorStatesResponseData data,
            PartitionStatePrecondition partitionStateCheck) {
        if (data.errorCode() != Errors.NONE.code()) {
            log.error("Error reading states from coordinator. Error code: {} and message: {}.",
                    data.errorCode(), data.errorMessage());
            return Optional.of(Errors.forCode(data.errorCode()));
        }
        for (var topicResult : data.topics()) {
            for (var partitionResult : topicResult.partitions()) {
                if (partitionResult.errorCode() != Errors.NONE.code()) {
                    log.error("Error reading state from coordinator for partition {}-{}. Error code: {}.",
                            topicResult.topicName(), partitionResult.partitionIndex(), partitionResult.errorCode());
                    return Optional.of(Errors.forCode(partitionResult.errorCode()));
                }
                MirrorPartitionState remoteState = MirrorPartitionState.fromValue(partitionResult.state());
                MirrorPartitionState previousState = MirrorPartitionState.fromValue(partitionResult.previousState());
                if (!partitionStateCheck.test(remoteState, previousState)) {
                    log.error("Partition {}-{} is in {} state (previousState={}), expected {}",
                            topicResult.topicName(), partitionResult.partitionIndex(), remoteState, previousState,
                            partitionStateCheck.description());
                    return Optional.of(Errors.INVALID_CLUSTER_MIRROR_STATE);
                }
            }
        }
        return Optional.empty();
    }

    /**
     * Check applied to each partition's current coordinator state when validating admin requests.
     *
     * @param description human-readable description of the expected state, used in logs.
     * @param predicate   tests the partition's current and previous state.
     */
    record PartitionStatePrecondition(String description, BiPredicate<MirrorPartitionState, MirrorPartitionState> predicate) {
        /** Accepts partitions whose current state is one of the given states. */
        static PartitionStatePrecondition inStates(Set<MirrorPartitionState> states) {
            return new PartitionStatePrecondition("one of " + states, (current, previous) -> states.contains(current));
        }

        /**
         * Accepts partitions that the state machine allows to transition to {@code target}, delegating to
         * {@link MirrorPartitionFSM#isValidTransition}, so admin validation cannot drift apart from it.
         *
         * <p>Self-transitions are rejected, since the request would have no effect. {@code FAILED} partitions are
         * only accepted when {@code allowFromFailed} is set, mirroring the broker reconciliation, where only a
         * stop request leaves {@code FAILED} directly, while other requests wait for recovery.
         */
        static PartitionStatePrecondition canTransitionTo(MirrorPartitionState target, boolean allowFromFailed) {
            return new PartitionStatePrecondition("a valid transition to " + target, (current, previous) ->
                    current != target
                            && (allowFromFailed || current != MirrorPartitionState.FAILED)
                            && MirrorPartitionFSM.isValidTransition(previous, current, target));
        }

        /** Accepts partitions that pass either this or the other precondition. */
        PartitionStatePrecondition or(PartitionStatePrecondition other) {
            return new PartitionStatePrecondition(description + " or " + other.description,
                    (current, previous) -> test(current, previous) || other.test(current, previous));
        }

        boolean test(MirrorPartitionState current, MirrorPartitionState previous) {
            return predicate.test(current, previous);
        }
    }
}
