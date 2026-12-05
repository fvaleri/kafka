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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.kafka.server.mirror.MirrorPartitionState.EPOCH_FENCING;
import static org.apache.kafka.server.mirror.MirrorPartitionState.FAILED;
import static org.apache.kafka.server.mirror.MirrorPartitionState.LOG_ALIGNMENT;
import static org.apache.kafka.server.mirror.MirrorPartitionState.MIRRORING;
import static org.apache.kafka.server.mirror.MirrorPartitionState.PAUSED;
import static org.apache.kafka.server.mirror.MirrorPartitionState.PAUSING;
import static org.apache.kafka.server.mirror.MirrorPartitionState.STOPPED;
import static org.apache.kafka.server.mirror.MirrorPartitionState.STOPPING;
import static org.apache.kafka.server.mirror.MirrorPartitionState.ULE_RECOVERY;
import static org.apache.kafka.server.mirror.MirrorPartitionState.UNKNOWN;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MirrorPartitionFSMTest {
    @ParameterizedTest(name = "{0} -> {1}")
    @MethodSource("validTransitions")
    void testValidTransitions(MirrorPartitionState source, MirrorPartitionState target) {
        assertTrue(MirrorPartitionFSM.isValidTransition(UNKNOWN, source, target));
    }

    // Transitions between states other than FAILED, which are tested separately along with self-transitions
    static Stream<Arguments> validTransitions() {
        return Stream.of(
                Arguments.of(UNKNOWN, LOG_ALIGNMENT),
                Arguments.of(STOPPED, LOG_ALIGNMENT),
                Arguments.of(MIRRORING, EPOCH_FENCING),
                Arguments.of(MIRRORING, ULE_RECOVERY),
                Arguments.of(MIRRORING, PAUSING),
                Arguments.of(LOG_ALIGNMENT, MIRRORING),
                Arguments.of(EPOCH_FENCING, MIRRORING),
                Arguments.of(PAUSED, MIRRORING),
                Arguments.of(ULE_RECOVERY, MIRRORING),
                Arguments.of(PAUSING, PAUSED),
                Arguments.of(MIRRORING, STOPPING),
                Arguments.of(PAUSED, STOPPING),
                Arguments.of(STOPPING, STOPPED),
                // Abandoning the alignment, which needs the source cluster: nothing was mirrored since the last stop
                Arguments.of(LOG_ALIGNMENT, STOPPED)
        );
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @MethodSource("invalidTransitions")
    void testInvalidTransitions(MirrorPartitionState source, MirrorPartitionState target) {
        assertFalse(MirrorPartitionFSM.isValidTransition(UNKNOWN, source, target));
    }

    static Stream<Arguments> invalidTransitions() {
        Set<List<MirrorPartitionState>> valid = validTransitions()
                .map(args -> List.of((MirrorPartitionState) args.get()[0], (MirrorPartitionState) args.get()[1]))
                .collect(Collectors.toSet());
        return Arrays.stream(MirrorPartitionState.values())
                .filter(source -> source != FAILED)
                .flatMap(source -> Arrays.stream(MirrorPartitionState.values())
                        .filter(target -> target != FAILED && target != source)
                        .filter(target -> !valid.contains(List.of(source, target)))
                        .map(target -> Arguments.of(source, target)));
    }

    @ParameterizedTest
    @EnumSource(MirrorPartitionState.class)
    void testSelfTransitionsAreValid(MirrorPartitionState state) {
        for (MirrorPartitionState previousState : MirrorPartitionState.values()) {
            assertTrue(MirrorPartitionFSM.isValidTransition(previousState, state, state));
        }
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class, names = "UNKNOWN", mode = EnumSource.Mode.EXCLUDE)
    void testTransitionsToUnknownAreInvalid(MirrorPartitionState state) {
        for (MirrorPartitionState previousState : MirrorPartitionState.values()) {
            assertFalse(MirrorPartitionFSM.isValidTransition(previousState, state, UNKNOWN));
        }
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class, names = "UNKNOWN", mode = EnumSource.Mode.EXCLUDE)
    void testKnownStatesCanTransitionToFailed(MirrorPartitionState state) {
        assertTrue(MirrorPartitionFSM.isValidTransition(UNKNOWN, state, FAILED));
    }


    @ParameterizedTest(name = "{0}/{1} for {2} -> {3}")
    @MethodSource("nextStatesTowards")
    void testNextStateTowards(MirrorPartitionState previousState,
                              MirrorPartitionState currentState,
                              MirrorPartitionState desiredState,
                              Optional<MirrorPartitionState> expected) {
        assertEquals(expected, MirrorPartitionFSM.nextStateTowards(previousState, currentState, desiredState));
    }

    @Test
    void testNextStateTowardsIsAlwaysAValidStateChange() {
        for (MirrorPartitionState previousState : MirrorPartitionState.values()) {
            for (MirrorPartitionState currentState : MirrorPartitionState.values()) {
                for (MirrorPartitionState desiredState : MirrorPartitionState.values()) {
                    MirrorPartitionFSM.nextStateTowards(previousState, currentState, desiredState).ifPresent(target -> {
                        String transition = previousState + "/" + currentState + " -> " + target + " for " + desiredState;
                        assertNotEquals(currentState, target, "Self-transition " + transition);
                        assertTrue(MirrorPartitionFSM.isValidTransition(previousState, currentState, target),
                                "Invalid transition " + transition);
                    });
                }
            }
        }
    }

    static Stream<Arguments> nextStatesTowards() {
        return Stream.of(
                // Stop
                Arguments.of(UNKNOWN, MIRRORING, STOPPED, Optional.of(STOPPING)),
                Arguments.of(UNKNOWN, PAUSED, STOPPED, Optional.of(STOPPING)),
                Arguments.of(UNKNOWN, LOG_ALIGNMENT, STOPPED, Optional.of(STOPPED)),
                Arguments.of(MIRRORING, FAILED, STOPPED, Optional.of(STOPPING)),
                Arguments.of(PAUSED, FAILED, STOPPED, Optional.of(STOPPING)),
                Arguments.of(LOG_ALIGNMENT, FAILED, STOPPED, Optional.of(STOPPED)),
                Arguments.of(STOPPING, FAILED, STOPPED, Optional.of(STOPPING)),
                Arguments.of(EPOCH_FENCING, FAILED, STOPPED, Optional.empty()),
                Arguments.of(UNKNOWN, EPOCH_FENCING, STOPPED, Optional.empty()),
                Arguments.of(UNKNOWN, ULE_RECOVERY, STOPPED, Optional.empty()),
                Arguments.of(UNKNOWN, PAUSING, STOPPED, Optional.empty()),
                Arguments.of(UNKNOWN, STOPPING, STOPPED, Optional.empty()),
                Arguments.of(UNKNOWN, STOPPED, STOPPED, Optional.empty()),
                Arguments.of(UNKNOWN, UNKNOWN, STOPPED, Optional.empty()),
                // Pause
                Arguments.of(UNKNOWN, MIRRORING, PAUSED, Optional.of(PAUSING)),
                Arguments.of(UNKNOWN, PAUSING, PAUSED, Optional.empty()),
                Arguments.of(UNKNOWN, PAUSED, PAUSED, Optional.empty()),
                Arguments.of(UNKNOWN, EPOCH_FENCING, PAUSED, Optional.empty()),
                Arguments.of(UNKNOWN, STOPPED, PAUSED, Optional.empty()),
                Arguments.of(MIRRORING, FAILED, PAUSED, Optional.empty()),
                // Mirror (start or resume)
                Arguments.of(UNKNOWN, PAUSED, MIRRORING, Optional.of(MIRRORING)),
                Arguments.of(UNKNOWN, STOPPED, MIRRORING, Optional.of(LOG_ALIGNMENT)),
                Arguments.of(UNKNOWN, UNKNOWN, MIRRORING, Optional.of(LOG_ALIGNMENT)),
                Arguments.of(UNKNOWN, MIRRORING, MIRRORING, Optional.empty()),
                Arguments.of(UNKNOWN, LOG_ALIGNMENT, MIRRORING, Optional.empty()),
                Arguments.of(UNKNOWN, PAUSING, MIRRORING, Optional.empty()),
                Arguments.of(PAUSED, FAILED, MIRRORING, Optional.empty()),
                // Topic no longer associated with a mirror
                Arguments.of(UNKNOWN, STOPPED, UNKNOWN, Optional.empty()),
                Arguments.of(UNKNOWN, PAUSED, UNKNOWN, Optional.empty()),
                Arguments.of(UNKNOWN, UNKNOWN, UNKNOWN, Optional.empty())
        );
    }

    @Test
    void testUnknownCannotTransitionToFailed() {
        // There would be no previous state to recover to
        for (MirrorPartitionState previousState : MirrorPartitionState.values()) {
            assertFalse(MirrorPartitionFSM.isValidTransition(previousState, UNKNOWN, FAILED));
        }
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class, names = {"UNKNOWN", "FAILED"}, mode = EnumSource.Mode.EXCLUDE)
    void testFailedCanRecoverToPreviousState(MirrorPartitionState previousState) {
        assertTrue(MirrorPartitionFSM.isValidTransition(previousState, FAILED, previousState));
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class, names = "FAILED", mode = EnumSource.Mode.EXCLUDE)
    void testFailedWithUnknownPreviousStateCannotLeave(MirrorPartitionState target) {
        assertFalse(MirrorPartitionFSM.isValidTransition(UNKNOWN, FAILED, target));
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class, names = {"MIRRORING", "PAUSED", "STOPPING"})
    void testFailedCanTransitionToStopping(MirrorPartitionState previousState) {
        assertTrue(MirrorPartitionFSM.isValidTransition(previousState, FAILED, STOPPING));
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class,
            names = {"LOG_ALIGNMENT", "EPOCH_FENCING", "ULE_RECOVERY", "PAUSING", "STOPPED"})
    void testFailedCannotTransitionToStoppingFromOtherStates(MirrorPartitionState previousState) {
        assertFalse(MirrorPartitionFSM.isValidTransition(previousState, FAILED, STOPPING));
    }

    @ParameterizedTest
    @EnumSource(value = MirrorPartitionState.class,
            names = {"MIRRORING", "PAUSED", "EPOCH_FENCING", "ULE_RECOVERY", "PAUSING"})
    void testFailedCannotSkipStopping(MirrorPartitionState previousState) {
        assertFalse(MirrorPartitionFSM.isValidTransition(previousState, FAILED, STOPPED));
    }

    @Test
    void testFailedDuringLogAlignmentCanTransitionToStopped() {
        assertTrue(MirrorPartitionFSM.isValidTransition(LOG_ALIGNMENT, FAILED, STOPPED));
    }

    @Test
    void testNullArgumentsAreInvalid() {
        assertFalse(MirrorPartitionFSM.isValidTransition(UNKNOWN, null, MIRRORING));
        assertFalse(MirrorPartitionFSM.isValidTransition(UNKNOWN, MIRRORING, null));
        assertFalse(MirrorPartitionFSM.isValidTransition(null, FAILED, MIRRORING));
    }
    @Test
    void testNextStopState() {
        assertEquals(Optional.of(STOPPING), MirrorPartitionFSM.nextStopState(UNKNOWN, MIRRORING));
        assertEquals(Optional.of(STOPPING), MirrorPartitionFSM.nextStopState(UNKNOWN, PAUSED));
        assertEquals(Optional.of(STOPPED), MirrorPartitionFSM.nextStopState(UNKNOWN, LOG_ALIGNMENT));
        assertEquals(Optional.of(STOPPING), MirrorPartitionFSM.nextStopState(MIRRORING, FAILED));
        assertEquals(Optional.of(STOPPING), MirrorPartitionFSM.nextStopState(PAUSED, FAILED));
        assertEquals(Optional.of(STOPPED), MirrorPartitionFSM.nextStopState(LOG_ALIGNMENT, FAILED));
        assertEquals(Optional.empty(), MirrorPartitionFSM.nextStopState(EPOCH_FENCING, FAILED));
        assertEquals(Optional.empty(), MirrorPartitionFSM.nextStopState(UNKNOWN, FAILED));
        assertEquals(Optional.empty(), MirrorPartitionFSM.nextStopState(UNKNOWN, UNKNOWN));
        assertEquals(Optional.empty(), MirrorPartitionFSM.nextStopState(UNKNOWN, EPOCH_FENCING));
    }
}
