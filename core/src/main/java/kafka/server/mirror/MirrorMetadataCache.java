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

import org.apache.kafka.common.LastMirror;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.server.mirror.MirrorPartition;
import org.apache.kafka.server.mirror.MirrorPartitionMetadata;
import org.apache.kafka.server.mirror.MirrorPartitionState;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Broker-side copy of mirror partition state, plus the source cluster leader of each mirrored partition.
 *
 * <p>The mirror coordinator owns the partition state, but the produce and fetch paths need it synchronously on every
 * request, which a coordinator round trip cannot provide. The copy is filled from coordinator reads and updated on
 * accepted writes. Updates carrying an older state epoch than the cached entry are ignored, so late completions never
 * overwrite newer state.
 */
public class MirrorMetadataCache {
    private static final Logger LOG = LoggerFactory.getLogger(MirrorMetadataCache.class);

    private final Map<MirrorPartition, MirrorPartitionMetadata> mirrorPartitions = new ConcurrentHashMap<>();
    private final Map<String, Map<TopicPartition, SourceClusterLeader>> sourceLeaders = new ConcurrentHashMap<>();

    public static MirrorMetadataCache empty() {
        return new MirrorMetadataCache();
    }

    private MirrorMetadataCache() { }

    public void clear() {
        mirrorPartitions.clear();
        sourceLeaders.clear();
    }

    /**
     * Installs partition metadata returned by a coordinator read. Ignored unless its state epoch is newer than the
     * cached one.
     *
     * @param mp       the mirror partition.
     * @param metadata the metadata returned by the coordinator.
     */
    public void updatePartitionMetadata(MirrorPartition mp, MirrorPartitionMetadata metadata) {
        mirrorPartitions.compute(mp, (key, existing) -> {
            if (existing != null && existing.stateEpoch() >= metadata.stateEpoch()) {
                if (existing.stateEpoch() > metadata.stateEpoch()) {
                    LOG.debug("Skipping stale metadata update for {}: existing stateEpoch {} > incoming {}",
                            mp, existing.stateEpoch(), metadata.stateEpoch());
                }
                return existing;
            }
            return metadata;
        });
    }

    /**
     * Updates the state after a transition accepted by the coordinator, computing the new metadata locally.
     * Returns true if the transition was applied, false if a newer stateEpoch already superseded it.
     */
    public boolean updatePartitionState(
            MirrorPartition mp, MirrorPartitionState state, int stateEpoch,
            String errorMessage, boolean nonRetryable, short maxRetryAttempts
    ) {
        MirrorPartitionMetadata updated = mirrorPartitions.compute(mp, (key, current) -> {
            MirrorPartitionMetadata existing = MirrorPartitionMetadata.orEmpty(current);
            if (existing.stateEpoch() > stateEpoch) {
                LOG.debug("Skipping stale state update for {}: existing stateEpoch {} > incoming {}",
                        mp, existing.stateEpoch(), stateEpoch);
                return current;
            }
            // A read may already have installed this transition; do not increment retries twice
            if (existing.stateEpoch() == stateEpoch && current != null) {
                return current;
            }
            return MirrorPartitionMetadata.applyStateTransition(existing, state, stateEpoch,
                    Optional.ofNullable(errorMessage), nonRetryable, false, maxRetryAttempts);
        });
        return updated != null && updated.stateEpoch() == stateEpoch && updated.state() == state;
    }

    /**
     * Advances the cached last mirror epoch after the coordinator confirms persistence.
     * Each LME write bumps the coordinator stateEpoch, so a higher stateEpoch always
     * carries a newer position and stale completions are rejected.
     */
    public void updateLastMirrorEpoch(MirrorPartition mp, int stateEpoch, LastMirror position) {
        mirrorPartitions.computeIfPresent(mp, (key, existing) -> {
            if (existing.stateEpoch() > stateEpoch) {
                LOG.debug("Skipping stale LastMirrorEpoch update for {}: existing stateEpoch {} > incoming {}",
                        mp, existing.stateEpoch(), stateEpoch);
                return existing;
            }
            return new MirrorPartitionMetadata.Builder(existing)
                    .withLastMirror(position)
                    .withStateEpoch(stateEpoch)
                    .build();
        });
    }

    public void clearFailedState(MirrorPartition mp, int stateEpoch) {
        mirrorPartitions.computeIfPresent(mp, (key, existing) -> {
            if (existing.stateEpoch() != stateEpoch || existing.state() != MirrorPartitionState.MIRRORING) {
                return existing;
            }
            return new MirrorPartitionMetadata.Builder(existing)
                    .withErrorMessage(Optional.empty())
                    .withRetryAttempt((short) 0)
                    .withPreviousState(MirrorPartitionState.UNKNOWN)
                    .build();
        });
    }

    /**
     * Runs an action only if the partition is in the expected state, atomically with respect to its state updates.
     * The action runs under the partition's map lock, so it must be short and must not access the same partition in
     * this cache, directly or through callbacks.
     *
     * @param mp            the mirror partition.
     * @param expectedState the state the partition must be in.
     * @param action        the action to run.
     * @return {@code true} if the action ran, {@code false} otherwise.
     */
    public boolean runIfInState(MirrorPartition mp, MirrorPartitionState expectedState, Runnable action) {
        boolean[] ran = {false};
        mirrorPartitions.computeIfPresent(mp, (key, existing) -> {
            if (existing.state() == expectedState) {
                action.run();
                ran[0] = true;
            }
            return existing;
        });
        return ran[0];
    }

    public Set<MirrorPartition> getMirrorPartitions() {
        return mirrorPartitions.keySet();
    }

    public MirrorPartitionMetadata getPartitionMetadata(MirrorPartition mp) {
        return MirrorPartitionMetadata.orEmpty(mirrorPartitions.get(mp));
    }

    public void removePartitionMetadata(MirrorPartition mp) {
        mirrorPartitions.remove(mp);
    }

    public void removePartitionMeatadata(String mirrorName) {
        mirrorPartitions.keySet().removeIf(key -> key.mirrorName().equals(mirrorName));
    }

    public Optional<SourceClusterLeader> getSourceClusterLeader(String mirrorName, TopicPartition tp) {
        var partitionLeaders = sourceLeaders.get(mirrorName);
        if (partitionLeaders != null) {
            SourceClusterLeader leader = partitionLeaders.get(tp);
            if (leader != null) {
                return Optional.of(leader);
            }
        }
        return Optional.empty();
    }

    public void updateSourceClusterLeader(String mirrorName, TopicPartition tp, SourceClusterLeader leader) {
        sourceLeaders.computeIfAbsent(mirrorName, k -> new ConcurrentHashMap<>()).put(tp, leader);
    }

    public void removeSourceClusterLeaders(String mirrorName) {
        sourceLeaders.remove(mirrorName);
    }

    public record SourceClusterLeader(Optional<Node> node, int leaderEpoch) { }
}
