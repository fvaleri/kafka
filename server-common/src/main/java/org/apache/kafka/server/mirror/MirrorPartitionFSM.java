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
 * <p>Self-transitions are always valid. The rules answer three questions, from the most general to the most specific:
 * <ul>
 *   <li>{@link #isValidTransition}: whether a transition is allowed. The coordinator enforces it when writing a
 *       transition (through {@link MirrorPartitionMetadata#applyStateTransition}), and the broker uses it to validate
 *       admin requests, so that they cannot drift apart.</li>
 *   <li>{@link #nextStopState}: which of the stop transitions applies from a given state.</li>
 *   <li>{@link #nextStateTowards}: which transition moves a partition towards the desired state of its topic. The
 *       broker leading the partition uses it to reconcile the desired state, both when it changes and whenever the
 *       partition reaches a state from which a previously requested change can be applied.</li>
 * </ul>
 */
public final class MirrorPartitionFSM {
    private MirrorPartitionFSM() { }

    /**
     * Checks whether a transition from {@code currentState} to {@code targetState} is valid.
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

    /**
     * Returns the transition that moves a partition towards the desired state of its topic, or empty if there is none:
     * the partition is already there, or it must first reach a state from which the desired one can be applied
     * (e.g. a pause requested during {@code EPOCH_FENCING} waits for {@code MIRRORING}, and a resume requested
     * during {@code FAILED} waits for the recovery to {@code PAUSED}). The returned transition is always valid and
     * never a self-transition.
     *
     * <ul>
     *   <li>{@code STOPPED}: the {@link #nextStopState}, unless already {@code STOPPING} or {@code STOPPED}.</li>
     *   <li>{@code PAUSED}: {@code PAUSING} from {@code MIRRORING}.</li>
     *   <li>{@code MIRRORING}: {@code MIRRORING} from {@code PAUSED} (resume), or {@code LOG_ALIGNMENT} from
     *       {@code STOPPED} or {@code UNKNOWN} (start).</li>
     *   <li>Any other desired state (e.g. {@code UNKNOWN} for a topic no longer associated with a mirror): none.</li>
     * </ul>
     *
     * @param previousState the state recorded before entering {@code FAILED}.
     * @param currentState  the current state.
     * @param desiredState  the desired state of the topic.
     * @return the transition towards the desired state, or empty if there is none from the current state.
     */
    public static Optional<MirrorPartitionState> nextStateTowards(MirrorPartitionState previousState,
                                                                  MirrorPartitionState currentState,
                                                                  MirrorPartitionState desiredState) {
        return switch (desiredState) {
            case STOPPED -> currentState == MirrorPartitionState.STOPPED || currentState == MirrorPartitionState.STOPPING
                    ? Optional.empty() : nextStopState(previousState, currentState);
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

    /**
     * Returns the stop transition allowed from the given state: {@code STOPPING} to run the cleanup sequence,
     * or {@code STOPPED} directly when there is nothing to clean up (e.g. abandoning {@code LOG_ALIGNMENT}).
     *
     * @param previousState the state recorded before entering {@code FAILED}.
     * @param currentState  the current state.
     * @return the next stop state, or empty if the partition cannot be stopped from its current state.
     */
    public static Optional<MirrorPartitionState> nextStopState(MirrorPartitionState previousState,
                                                               MirrorPartitionState currentState) {
        if (isValidTransition(previousState, currentState, MirrorPartitionState.STOPPING)) {
            return Optional.of(MirrorPartitionState.STOPPING);
        }
        if (isValidTransition(previousState, currentState, MirrorPartitionState.STOPPED)) {
            return Optional.of(MirrorPartitionState.STOPPED);
        }
        return Optional.empty();
    }
}
