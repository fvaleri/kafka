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
package org.apache.kafka.common;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class TopicPartitionInfoTest {
    private final Node leader = new Node(0, "localhost", 9092);
    private final Node replica1 = new Node(1, "localhost", 9093);
    private final Node replica2 = new Node(2, "localhost", 9094);
    private final List<Node> replicas = List.of(leader, replica1, replica2);
    private final List<Node> isr = List.of(leader, replica1);
    private final List<Node> offlineReplicas = List.of(replica2);

    @Test
    public void testConstructorWithOfflineReplicas() {
        TopicPartitionInfo info = new TopicPartitionInfo(0, leader, replicas, isr, List.of(replica1), List.of(replica2), offlineReplicas);
        assertEquals(0, info.partition());
        assertEquals(leader, info.leader());
        assertEquals(replicas, info.replicas());
        assertEquals(isr, info.isr());
        assertEquals(List.of(replica1), info.elr());
        assertEquals(List.of(replica2), info.lastKnownElr());
        assertEquals(offlineReplicas, info.offlineReplicas());
    }

    @Test
    public void testLegacyConstructorsReturnNullOfflineReplicas() {
        TopicPartitionInfo sixArgInfo = new TopicPartitionInfo(0, leader, replicas, isr, List.of(replica1), List.of(replica2));
        assertNull(sixArgInfo.offlineReplicas());
        TopicPartitionInfo fourArgInfo = new TopicPartitionInfo(0, leader, replicas, isr);
        assertNull(fourArgInfo.offlineReplicas());
        assertNull(fourArgInfo.elr());
        assertNull(fourArgInfo.lastKnownElr());
    }

    @Test
    public void testConstructorAcceptsUnknownFields() {
        TopicPartitionInfo info = new TopicPartitionInfo(0, leader, replicas, isr, null, null, null);
        assertNull(info.elr());
        assertNull(info.lastKnownElr());
        assertNull(info.offlineReplicas());
    }

    @Test
    public void testOfflineReplicasAreUnmodifiable() {
        TopicPartitionInfo info = new TopicPartitionInfo(0, leader, replicas, isr, null, null, offlineReplicas);
        assertThrows(UnsupportedOperationException.class, () -> info.offlineReplicas().add(leader));
    }

    @Test
    public void testEqualsAndHashCode() {
        TopicPartitionInfo info = new TopicPartitionInfo(0, leader, replicas, isr, List.of(replica1), List.of(replica2), offlineReplicas);
        TopicPartitionInfo sameInfo = new TopicPartitionInfo(0, leader, replicas, isr, List.of(replica1), List.of(replica2), offlineReplicas);
        assertEquals(info, sameInfo);
        assertEquals(info.hashCode(), sameInfo.hashCode());

        TopicPartitionInfo emptyOffline = new TopicPartitionInfo(0, leader, replicas, isr, List.of(replica1), List.of(replica2), List.of());
        assertNotEquals(info, emptyOffline);

        TopicPartitionInfo noOffline = new TopicPartitionInfo(0, leader, replicas, isr, List.of(replica1), List.of(replica2));
        assertNotEquals(info, noOffline);
        assertNotEquals(emptyOffline, noOffline);
    }

    @Test
    public void testToString() {
        TopicPartitionInfo info = new TopicPartitionInfo(0, leader, replicas, isr, List.of(replica1), List.of(replica2), offlineReplicas);
        assertEquals("(partition=0, leader=" + leader + ", replicas=" + join(replicas) + ", isr=" + join(isr) +
            ", elr=" + join(List.of(replica1)) + ", lastKnownElr=" + join(List.of(replica2)) +
            ", offlineReplicas=" + join(offlineReplicas) + ")", info.toString());

        TopicPartitionInfo legacyInfo = new TopicPartitionInfo(0, leader, replicas, isr);
        assertEquals("(partition=0, leader=" + leader + ", replicas=" + join(replicas) + ", isr=" + join(isr) +
            ", elr=N/A, lastKnownElr=N/A, offlineReplicas=N/A)", legacyInfo.toString());
    }

    private static String join(List<Node> nodes) {
        return nodes.stream().map(Node::toString).collect(Collectors.joining(", "));
    }
}
