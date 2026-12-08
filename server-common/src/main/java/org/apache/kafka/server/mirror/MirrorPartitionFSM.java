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

import java.util.Optional;

/**
 * The finite state machine (FSM) of a mirror partition, as defined in KIP-1279.
 *
 * <p>The transitions between states other than {@code FAILED} are:
 * <pre>{@code
 *                                         +---------------+  +--------------+
 *                                         | EPOCH_FENCING |  | ULE_RECOVERY |
 *                                         +---------------+  +--------------+
 *                                            ^         |        ^        |
 *                                            |         v        |        v
 *  +---------+     +---------------+      +----------------------------------+
 *  | UNKNOWN |---->| LOG_ALIGNMENT |----->|            MIRRORING             |
 *  +---------+     +---------------+      +----------------------------------+
 *                      ^         |           |       |              ^
 *                      |         |           |       v              |
 *                      |         |           |   +---------+    +--------+
 *                      |         |           |   | PAUSING |--->| PAUSED |
 *                      |         |           |   +---------+    +--------+
 *                      |         |           v                      |
 *                      |         |      +----------+                |
 *                      |         |      | STOPPING |<---------------+
 *                      |         |      +----------+
 *                      |         |           |
 *                      |         |           |
 *                      |         v           v
 *                      |    +-------------------+
 *                      +----|      STOPPED      |
 *                           +-------------------+
 * }</pre>
 *
 * <p>Any state except {@code UNKNOWN} can transition to {@code FAILED}, which can only be left for:
 * <pre>{@code
 * FAILED ---> previous state  (automatic retry or manual recovery)
 * FAILED ---> STOPPING        (previous state MIRRORING or PAUSED)
 * FAILED ---> STOPPED         (previous state LOG_ALIGNMENT)
 * }</pre>
 *
 * <p>Self-transitions are always valid.
 */
public final class MirrorPartitionFSM {
    private MirrorPartitionFSM() { }

    /**
     * Checks whether a transition from {@code currentState} to {@code targetState} is valid. The coordinator enforces
     * it when writing a transition (through {@link MirrorPartitionMetadata#applyStateTransition}), and the broker uses
     * it to validate admin requests, so that they cannot drift apart.
     *
     * <p>Self-transitions are always valid because they are used when a new leader takes over a partition and needs to
     * reassert the current state (write the state again with its leader epoch), to update mirror metadata without
     * changing state (repeated failures, retry resets), to re-trigger side effects on the same leader (mirror config
     * change that requires a reconnect) and for idempotence (resend after an ambiguous failure).
     *
     * <p>The previous state is needed because {@code FAILED} is a single state for failures in any other state,
     * while the ways out of it depend on where the partition failed: recovery must resume the work that failed
     * (e.g. alignment or stopping), and stopping depends on what there is to clean up ({@code STOPPING} after
     * mirroring, {@code STOPPED} directly after alignment). Recording the previous state avoids one failed state
     * per origin. It is ignored when the current state is not {@code FAILED}.
     *
     * <p>A partition in {@code LOG_ALIGNMENT}, or in {@code FAILED} whose previous state was {@code LOG_ALIGNMENT},
     * may transition directly to {@code STOPPED}, abandoning the alignment. Alignment needs the source cluster to
     * progress, and nothing has been mirrored since the last stop (no fetchers, no mirrored records, last mirror
     * epoch unchanged), so there is nothing to clean up. This way the partition can be stopped (and the mirror
     * deleted) while the source cluster is unreachable. Otherwise, a partition cannot transition directly to
     * {@code STOPPED}; it must go through {@code STOPPING} first to ensure the cleanup sequence runs.
     *
     * @param previousState   the state recorded before entering {@code FAILED}.
     * @param currentState    the current state.
     * @param targetState     the desired target state.
     * @return {@code true} if the transition is valid, {@code false} otherwise.
     */
    @SuppressWarnings({"NPathComplexity", "CyclomaticComplexity"})
    public static boolean isValidTransition(MirrorPartitionState previousState,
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
            return switch (targetState) {
                // Stop without recovering to a state that may fail again (e.g. the source is unreachable)
                case STOPPING -> previousState == MirrorPartitionState.MIRRORING
                        || previousState == MirrorPartitionState.PAUSED;
                // Abandon the alignment, which has nothing to clean up
                case STOPPED -> previousState == MirrorPartitionState.LOG_ALIGNMENT;
                default -> false;
            };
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

    /**
     * Returns the transition that moves a partition towards the desired state of its topic, or empty if there is none.
     * The broker leading the partition uses it to reconcile the desired state, both when it changes and whenever the
     * partition reaches a state from which a previously requested change can be applied.
     *
     * <p>The desired state is the intent of the last admin request on the topic (start, stop, pause or resume),
     * recorded in the {@code __cluster_metadata} log by the controller, while the current state is where the partition
     * is, recorded in the {@code __mirror_state} log by the coordinator. Both are needed because the same current state
     * calls for a different step depending on the intent (e.g. {@code MIRRORING} moves to {@code PAUSING} for a pause,
     * to {@code STOPPING} for a stop, and stays for a resume), and because a request cannot always be applied right
     * away (transient states, failures): the desired state is the durable record of the intent, which reconciliation
     * applies until the partition gets there.
     *
     * <p>Next state could be empty when the partition is already there, or it must first reach a state from which the
     * desired one can be applied (e.g. a pause requested during {@code EPOCH_FENCING} waits for {@code MIRRORING}, and
     * a resume requested during {@code FAILED} waits for the recovery to {@code PAUSED}). The returned transition is
     * always valid and never a self-transition.
     *
     * @param previousState the state recorded before entering {@code FAILED}.
     * @param currentState  the current state.
     * @param desiredState  the desired state of the topic.
     * @return the transition towards the desired state, or empty if there is none from the current state.
     */
    public static Optional<MirrorPartitionState> nextState(MirrorPartitionState previousState,
                                                           MirrorPartitionState currentState,
                                                           MirrorPartitionState desiredState) {
        return switch (desiredState) {
            case STOPPED -> {
                if (currentState == MirrorPartitionState.STOPPED || currentState == MirrorPartitionState.STOPPING) {
                    yield Optional.empty();
                } else if (isValidTransition(previousState, currentState, MirrorPartitionState.STOPPING)) {
                    yield Optional.of(MirrorPartitionState.STOPPING);
                } else if (isValidTransition(previousState, currentState, MirrorPartitionState.STOPPED)) {
                    yield Optional.of(MirrorPartitionState.STOPPED);
                }
                yield Optional.empty();
            }
            case PAUSED -> currentState == MirrorPartitionState.MIRRORING
                    ? Optional.of(MirrorPartitionState.PAUSING) : Optional.empty();
            case MIRRORING -> switch (currentState) {
                case PAUSED -> Optional.of(MirrorPartitionState.MIRRORING);
                case STOPPED, UNKNOWN -> Optional.of(MirrorPartitionState.LOG_ALIGNMENT);
                default -> Optional.empty();
            };
            default -> Optional.empty();
        };
    }
}
