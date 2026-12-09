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
import java.util.function.Function;

/**
 * Broker-side copy of mirror partition state, plus the source cluster leader of each mirrored partition.
 */
public class MirrorMetadataCache {
    private static final Logger LOG = LoggerFactory.getLogger(MirrorMetadataCache.class);

    private final Map<MirrorPartition, MirrorPartitionMetadata> mirrorPartitions = new ConcurrentHashMap<>();
    private final Map<String, Map<TopicPartition, SourceClusterLeader>> sourceLeaders = new ConcurrentHashMap<>();

    public void clear() {
        mirrorPartitions.clear();
        sourceLeaders.clear();
    }

    /**
     * Updates partition metadata atomically, ignored unless its state epoch is newer than the cached one.
     *
     * @param mp     the mirror partition.
     * @param update computes the new metadata from the cached one, or returns empty to leave it unchanged.
     * @return whether the metadata changed.
     */
    public boolean updateMetadata(MirrorPartition mp,
                                  Function<MirrorPartitionMetadata, Optional<MirrorPartitionMetadata>> update) {
        boolean[] updated = {false};
        mirrorPartitions.compute(mp, (key, existing) -> {
            Optional<MirrorPartitionMetadata> metadata = update.apply(MirrorPartitionMetadata.orEmpty(existing));
            if (metadata.isEmpty()) {
                return existing;
            }
            if (existing != null && existing.stateEpoch() >= metadata.get().stateEpoch()) {
                if (existing.stateEpoch() > metadata.get().stateEpoch()) {
                    LOG.debug("Skipping stale metadata update for {}: existing stateEpoch {} > incoming {}",
                            mp, existing.stateEpoch(), metadata.get().stateEpoch());
                }
                return existing;
            }
            updated[0] = true;
            return metadata.get();
        });
        return updated[0];
    }

    /**
     * Runs an action only if the partition is in the expected state, atomically with respect to its state updates.
     *
     * @param mp            the mirror partition.
     * @param expectedState the state the partition must be in.
     * @param action        the action to run.
     * @return {@code true} if the action ran, {@code false} otherwise.
     */
    public boolean runWhileInState(MirrorPartition mp, MirrorPartitionState expectedState, Runnable action) {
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

    public Set<MirrorPartition> getPartitions() {
        return mirrorPartitions.keySet();
    }

    public MirrorPartitionMetadata getMetadata(MirrorPartition mp) {
        return MirrorPartitionMetadata.orEmpty(mirrorPartitions.get(mp));
    }

    public void removeMetadata(MirrorPartition mp) {
        mirrorPartitions.remove(mp);
    }

    public void removeMetadata(String mirrorName) {
        mirrorPartitions.keySet().removeIf(key -> key.mirrorName().equals(mirrorName));
    }

    public Optional<SourceClusterLeader> getSourceLeader(String mirrorName, TopicPartition tp) {
        var partitionLeaders = sourceLeaders.get(mirrorName);
        if (partitionLeaders != null) {
            SourceClusterLeader leader = partitionLeaders.get(tp);
            if (leader != null) {
                return Optional.of(leader);
            }
        }
        return Optional.empty();
    }

    public void updateSourceLeader(String mirrorName, TopicPartition tp, SourceClusterLeader leader) {
        sourceLeaders.computeIfAbsent(mirrorName, k -> new ConcurrentHashMap<>()).put(tp, leader);
    }

    public void removeSourceLeaders(String mirrorName) {
        sourceLeaders.remove(mirrorName);
    }

    public record SourceClusterLeader(Optional<Node> node, int leaderEpoch) { }
}
