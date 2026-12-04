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
package org.apache.kafka.server.mirror;

import org.apache.kafka.common.LastMirror;

import java.util.Objects;
import java.util.Optional;

/**
 * An immutable snapshot of the mirror metadata of a partition, which also implements the mirror partition state
 * machine defined in KIP-1279.
 *
 * <p>{@link #isValidStateTransition} defines which transitions are allowed, and {@link #applyStateTransition} computes
 * the metadata after a transition (error message, retry attempt count, previous state). Both the coordinator, when
 * writing a transition, and the broker, when validating admin requests, rely on them, so the rules live in one place.
 *
 * @param state          The {@link MirrorPartitionState}.
 * @param stateEpoch     The current state epoch for the partition, which tells when the cached metadata
 *                       can be safely updated.
 * @param lastMirror     The last mirror offset and epoch, or {@link LastMirror#EMPTY} if not available.
 * @param errorMessage   The error message when in {@code FAILED} state, or empty otherwise.
 * @param retryAttempt   The retry attempt count for the current failure/retry sequence, or 0 if no retries have
 *                       been recorded. {@link #NON_RETRYABLE_ERROR} indicates a non-retryable failure. The count
 *                       is preserved when recovering from {@code FAILED}.
 * @param previousState  The mirror partition state before entering {@code FAILED}, or {@code UNKNOWN} if not recorded.
 */
public record MirrorPartitionMetadata(
    MirrorPartitionState state,
    int stateEpoch,
    LastMirror lastMirror,
    Optional<String> errorMessage,
    short retryAttempt,
    MirrorPartitionState previousState
) {
    /**
     * The retry attempt of a partition which failed with a non-retryable error.
     */
    public static final short NON_RETRYABLE_ERROR = -1;

    /**
     * The metadata of a partition with no recorded state, with the default value of every field.
     */
    public static final MirrorPartitionMetadata EMPTY = new MirrorPartitionMetadata(
            MirrorPartitionState.UNKNOWN, 0, LastMirror.EMPTY, Optional.empty(), (short) 0, MirrorPartitionState.UNKNOWN);

    /**
     * Returns the given metadata if non-null, or {@link #EMPTY} otherwise.
     *
     * @param metadata the metadata to check, may be {@code null}.
     * @return the given metadata, or {@link #EMPTY} if {@code null}.
     */
    public static MirrorPartitionMetadata orEmpty(MirrorPartitionMetadata metadata) {
        return metadata != null ? metadata : EMPTY;
    }

    public MirrorPartitionMetadata {
        Objects.requireNonNull(state);
        if (stateEpoch < 0) {
            throw new IllegalArgumentException("stateEpoch must be non-negative");
        }
        Objects.requireNonNull(lastMirror);
        Objects.requireNonNull(errorMessage);
        if (retryAttempt < NON_RETRYABLE_ERROR) {
            throw new IllegalArgumentException("retryAttempt must be >= " + NON_RETRYABLE_ERROR);
        }
        Objects.requireNonNull(previousState);
    }

    /**
     * Returns whether the partition failed with a non-retryable error, which requires manual intervention.
     */
    public boolean isNonRetryableFailure() {
        return state == MirrorPartitionState.FAILED && retryAttempt == NON_RETRYABLE_ERROR;
    }

    public static class Builder {
        private MirrorPartitionState state;
        private int stateEpoch;
        private LastMirror lastMirror;
        private Optional<String> errorMessage;
        private short retryAttempt;
        private MirrorPartitionState previousState;

        /**
         * Creates a builder with the default value of every field, as in {@link #EMPTY}.
         */
        public Builder() {
            this(EMPTY);
        }

        /**
         * Creates a builder with the fields of the given metadata, so that only the fields which change need to be set.
         */
        public Builder(MirrorPartitionMetadata metadata) {
            this.state = metadata.state();
            this.stateEpoch = metadata.stateEpoch();
            this.lastMirror = metadata.lastMirror();
            this.errorMessage = metadata.errorMessage();
            this.retryAttempt = metadata.retryAttempt();
            this.previousState = metadata.previousState();
        }

        public Builder withState(MirrorPartitionState state) {
            this.state = Objects.requireNonNull(state);
            return this;
        }

        public Builder withStateEpoch(int stateEpoch) {
            this.stateEpoch = stateEpoch;
            return this;
        }

        public Builder withLastMirror(LastMirror lastMirror) {
            this.lastMirror = Objects.requireNonNull(lastMirror);
            return this;
        }

        public Builder withErrorMessage(Optional<String> errorMessage) {
            this.errorMessage = Objects.requireNonNull(errorMessage);
            return this;
        }

        public Builder withRetryAttempt(short retryAttempt) {
            this.retryAttempt = retryAttempt;
            return this;
        }

        public Builder withPreviousState(MirrorPartitionState previousState) {
            this.previousState = Objects.requireNonNull(previousState);
            return this;
        }

        public MirrorPartitionMetadata build() {
            return new MirrorPartitionMetadata(state, stateEpoch,
                    lastMirror, errorMessage, retryAttempt, previousState);
        }
    }

    /**
     * Transitions metadata to the given state and computes error-related fields.
     *
     * <p>When entering {@code FAILED}, sets the error message, computes the next retry attempt count, and records
     * the previous state. If the partition is already in {@code FAILED}, the previous state is preserved across
     * consecutive failures.
     *
     * <p>When recovering from {@code FAILED} to the recorded previous state (automatic retry), preserves the retry
     * attempt count and previous state, and clears the error message. This applies uniformly to every previous
     * state, so that repeated failures always accumulate towards the max retry attempts.
     *
     * <p>When transitioning to a different state in any other case (progress between non-FAILED states, or
     * leaving {@code FAILED} for a state other than the previous one, e.g. a stop that bypasses recovery),
     * clears all error fields, so that a later failure starts a fresh retry sequence.
     *
     * <p>On self-transitions, only clears the error message.
     *
     * <p>Successful operation in a steady state (e.g. {@code MIRRORING}) does not produce a state change, so the
     * retry count must be reset explicitly by the caller through {@code resetRetries}. The same applies to manual
     * recovery, which writes the previous state but must not inherit an exhausted retry count.
     *
     * @param current            the metadata before the transition.
     * @param targetState        the target state of the transition.
     * @param targetStateEpoch   the state epoch for the transition.
     * @param errorMessage       the error message to record, or empty if none.
     * @param nonRetryable       whether the error is non-retryable.
     * @param resetRetries       whether to reset the retry attempt count and previous state,
     *                           ignored when entering {@code FAILED}.
     * @param maxRetryAttempts   the upper bound for the retry attempt count.
     * @return the metadata after the transition.
     * @throws IllegalStateException if the transition is invalid.
     * @throws IllegalArgumentException if maxRetryAttempts is negative when entering {@code FAILED}.
     */
    public static MirrorPartitionMetadata applyStateTransition(MirrorPartitionMetadata current,
                                                               MirrorPartitionState targetState,
                                                               int targetStateEpoch,
                                                               Optional<String> errorMessage,
                                                               boolean nonRetryable,
                                                               boolean resetRetries,
                                                               short maxRetryAttempts) {
        Objects.requireNonNull(current);
        Objects.requireNonNull(targetState);
        Objects.requireNonNull(errorMessage);

        if (!isValidStateTransition(current.previousState(), current.state(), targetState)) {
            throw new IllegalStateException(
                    "Invalid mirror partition state transition: " + current.state() + " -> " + targetState +
                            (current.state() == MirrorPartitionState.FAILED
                                    ? " (previousState=" + current.previousState() + ")"
                                    : "")
            );
        }

        Optional<String> newErrorMessage;
        short newRetryAttempt = current.retryAttempt();
        MirrorPartitionState newPreviousState = current.previousState();

        if (targetState == MirrorPartitionState.FAILED) {
            if (maxRetryAttempts < 0) {
                throw new IllegalArgumentException("maxRetryAttempts must be non-negative");
            }

            newErrorMessage = errorMessage;

            if (nonRetryable || current.retryAttempt() == NON_RETRYABLE_ERROR) {
                newRetryAttempt = NON_RETRYABLE_ERROR;
            } else {
                newRetryAttempt = (short) Math.min(maxRetryAttempts, current.retryAttempt() + 1);
            }

            if (current.state() != MirrorPartitionState.FAILED) {
                newPreviousState = current.state();
            }

        } else if (current.state() == MirrorPartitionState.FAILED && targetState == current.previousState()) {
            // Automatic retry: keep retryAttempt and previousState so that consecutive failures accumulate
            // towards the max retry attempts, regardless of the state being recovered to
            newErrorMessage = Optional.empty();

        } else if (current.state() != targetState) {
            // Real progress, or leaving FAILED for a different state (e.g. stop bypassing recovery):
            // reset retry metadata to avoid inheriting exhausted or non-retryable counts
            newErrorMessage = Optional.empty();
            newRetryAttempt = (short) 0;
            newPreviousState = MirrorPartitionState.UNKNOWN;

        } else {
            // Self-transition: retry metadata is preserved unless explicitly reset below
            newErrorMessage = Optional.empty();
        }

        // Explicit reset when no state change marks success (e.g. fetch success while MIRRORING, manual
        // recovery). Ignored when entering FAILED, where the retry count comes from the failure sequence.
        if (resetRetries && targetState != MirrorPartitionState.FAILED) {
            newRetryAttempt = (short) 0;
            newPreviousState = MirrorPartitionState.UNKNOWN;
        }

        return new MirrorPartitionMetadata(targetState, targetStateEpoch, current.lastMirror(),
                newErrorMessage, newRetryAttempt, newPreviousState);
    }

    /**
     * Returns the stop target allowed by the state machine: {@code STOPPING} to run the cleanup sequence,
     * or {@code STOPPED} directly when there is nothing to clean up (e.g. abandoning {@code LOG_ALIGNMENT}).
     *
     * @param previousState the state recorded before entering {@code FAILED}.
     * @param currentState  the current state.
     * @return the stop target, or empty if the partition cannot be stopped from its current state.
     */
    public static Optional<MirrorPartitionState> stopTarget(MirrorPartitionState previousState,
                                                            MirrorPartitionState currentState) {
        if (isValidStateTransition(previousState, currentState, MirrorPartitionState.STOPPING)) {
            return Optional.of(MirrorPartitionState.STOPPING);
        }
        if (isValidStateTransition(previousState, currentState, MirrorPartitionState.STOPPED)) {
            return Optional.of(MirrorPartitionState.STOPPED);
        }
        return Optional.empty();
    }

    /**
     * Checks whether a transition from {@code currentState} to {@code targetState} is valid according to the
     * mirror partition state machine defined in KIP-1279.
     *
     * <p>This is the single source of truth for transition validity: it is enforced by
     * {@link #applyStateTransition} and also used to validate admin requests before they are accepted.
     *
     * <p>Self-transitions are always valid, and any state except {@code UNKNOWN} can transition to {@code FAILED}.
     * A transition out of {@code FAILED} is only permitted to the recorded previous state, provided that the
     * previous state is known.
     *
     * <p>Additionally, a partition in {@code FAILED} whose previous state was {@code MIRRORING} or {@code PAUSED}
     * may transition directly to {@code STOPPING}, so it can be stopped without recovering to a state that may
     * immediately fail again (e.g. when the source cluster is unreachable).
     *
     * <p>A partition in {@code LOG_ALIGNMENT}, or in {@code FAILED} whose previous state was {@code LOG_ALIGNMENT},
     * may transition directly to {@code STOPPED}, abandoning the alignment. Alignment needs the source cluster to
     * progress, and nothing has been mirrored since the last stop (no fetchers, no mirrored records, last mirror
     * epoch unchanged), so there is nothing to clean up. This way the partition can be stopped (and the mirror
     * deleted) while the source cluster is unreachable.
     *
     * <p>Otherwise, a partition cannot transition directly to {@code STOPPED}; it must go through
     * {@code STOPPING} first to ensure the cleanup sequence runs.
     *
     * @param previousState   the state recorded before entering {@code FAILED}.
     * @param currentState    the current state.
     * @param targetState     the desired target state.
     * @return {@code true} if the transition is valid, {@code false} otherwise.
     */
    @SuppressWarnings({"NPathComplexity", "CyclomaticComplexity"})
    public static boolean isValidStateTransition(MirrorPartitionState previousState,
                                                 MirrorPartitionState currentState,
                                                 MirrorPartitionState targetState) {
        if (currentState == null || targetState == null) {
            return false;
        }

        if (currentState == targetState) {
            return true;
        }

        if (currentState == MirrorPartitionState.FAILED) {
            if (previousState == null || previousState == MirrorPartitionState.UNKNOWN) {
                return false;
            }
            if (targetState == previousState) {
                return true;
            }
            return (targetState == MirrorPartitionState.STOPPING
                    && (previousState == MirrorPartitionState.MIRRORING
                        || previousState == MirrorPartitionState.PAUSED))
                    || (targetState == MirrorPartitionState.STOPPED
                        && previousState == MirrorPartitionState.LOG_ALIGNMENT);
        }

        return switch (targetState) {
            case LOG_ALIGNMENT -> currentState == MirrorPartitionState.UNKNOWN
                    || currentState == MirrorPartitionState.STOPPED;
            case EPOCH_FENCING, ULE_RECOVERY, PAUSING -> currentState == MirrorPartitionState.MIRRORING;
            case MIRRORING -> currentState == MirrorPartitionState.LOG_ALIGNMENT
                    || currentState == MirrorPartitionState.EPOCH_FENCING
                    || currentState == MirrorPartitionState.PAUSED
                    || currentState == MirrorPartitionState.ULE_RECOVERY;
            case PAUSED -> currentState == MirrorPartitionState.PAUSING;
            case STOPPING -> currentState == MirrorPartitionState.MIRRORING
                    || currentState == MirrorPartitionState.PAUSED;
            case STOPPED -> currentState == MirrorPartitionState.STOPPING
                    || currentState == MirrorPartitionState.LOG_ALIGNMENT;
            case FAILED -> currentState != MirrorPartitionState.UNKNOWN;
            case UNKNOWN -> false;
        };
    }
}
