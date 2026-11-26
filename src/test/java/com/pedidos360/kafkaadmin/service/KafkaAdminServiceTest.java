package com.pedidos360.kafkaadmin.service;

import com.pedidos360.kafkaadmin.dto.TopicAdminRequestDTO;
import com.pedidos360.kafkaadmin.dto.TopicConfigUpdateRequestDTO;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DeleteTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.config.TopicConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.Collection;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.*;

class KafkaAdminServiceTest {

    private final AdminClient adminClient = mock(AdminClient.class);
    private final KafkaAdminService service = new KafkaAdminService(adminClient);

    @Test
    @DisplayName("createTopic declara NewTopic con particiones, réplicas, retention.ms y cleanup.policy")
    @SuppressWarnings("unchecked")
    void createTopicSetsGovernanceConfigs() throws Exception {
        CreateTopicsResult result = mock(CreateTopicsResult.class);
        when(result.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(adminClient.createTopics(anyCollection())).thenReturn(result);

        TopicAdminRequestDTO dto = new TopicAdminRequestDTO();
        dto.setName("pedidos360.test.topic");
        dto.setPartitions(4);
        dto.setReplicationFactor((short) 1);
        dto.setRetentionMs(259200000L);
        dto.setCleanupPolicy("compact,delete");

        service.createTopic(dto);

        ArgumentCaptor<Collection<NewTopic>> captor = ArgumentCaptor.forClass(Collection.class);
        verify(adminClient).createTopics(captor.capture());
        NewTopic created = captor.getValue().iterator().next();

        assertEquals("pedidos360.test.topic", created.name());
        assertEquals(4, created.numPartitions());
        assertEquals((short) 1, created.replicationFactor());
        assertEquals("259200000", created.configs().get(TopicConfig.RETENTION_MS_CONFIG));
        assertEquals("compact,delete", created.configs().get(TopicConfig.CLEANUP_POLICY_CONFIG));
    }

    @Test
    @DisplayName("deleteTopic invoca AdminClient.deleteTopics con el nombre limpio")
    void deleteTopicCallsAdminClient() throws Exception {
        DeleteTopicsResult result = mock(DeleteTopicsResult.class);
        when(result.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(adminClient.deleteTopics(anyCollection())).thenReturn(result);

        service.deleteTopic("  pedidos360.test.topic  ");

        verify(adminClient).deleteTopics(argThat((Collection<String> c) -> c.contains("pedidos360.test.topic")));
    }

    @Test
    @DisplayName("updateTopicConfig sin ningún parámetro lanza IllegalArgumentException")
    void updateTopicConfigEmptyThrows() {
        TopicConfigUpdateRequestDTO empty = new TopicConfigUpdateRequestDTO();
        assertThrows(IllegalArgumentException.class,
                () -> service.updateTopicConfig("pedidos360.ordenes.eventos", empty));
    }
}
