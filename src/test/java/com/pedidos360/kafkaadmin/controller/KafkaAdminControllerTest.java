package com.pedidos360.kafkaadmin.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.kafkaadmin.dto.TopicAdminRequestDTO;
import com.pedidos360.kafkaadmin.dto.TopicConfigUpdateRequestDTO;
import com.pedidos360.kafkaadmin.exception.GlobalExceptionHandler;
import com.pedidos360.kafkaadmin.service.KafkaAdminService;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(KafkaAdminController.class)
@Import(GlobalExceptionHandler.class)
class KafkaAdminControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockBean
    private KafkaAdminService kafkaAdminService;

    @Test
    @DisplayName("POST /api/kafka-admin/topics crea tópico válido y devuelve 201 Created")
    void createValidTopicReturns201() throws Exception {
        TopicAdminRequestDTO req = new TopicAdminRequestDTO();
        req.setName("pedidos360.demo.eventos");
        req.setPartitions(3);
        req.setReplicationFactor((short) 1);
        req.setRetentionMs(604800000L);
        req.setCleanupPolicy("delete");

        mockMvc.perform(post("/api/kafka-admin/topics")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.topico").value("pedidos360.demo.eventos"));

        verify(kafkaAdminService).createTopic(any(TopicAdminRequestDTO.class));
    }

    @Test
    @DisplayName("POST /api/kafka-admin/topics rechaza nombre vacío o prefijo reservado '__' con 400")
    void createInvalidTopicReturns400() throws Exception {
        TopicAdminRequestDTO empty = new TopicAdminRequestDTO();
        empty.setName("   ");

        mockMvc.perform(post("/api/kafka-admin/topics")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(empty)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detalles.name").exists());

        TopicAdminRequestDTO reserved = new TopicAdminRequestDTO();
        reserved.setName("__consumer_offsets_fake");
        reserved.setCleanupPolicy("invalid_policy");

        mockMvc.perform(post("/api/kafka-admin/topics")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(reserved)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detalles.name").exists())
                .andExpect(jsonPath("$.detalles.cleanupPolicy").exists());

        verifyNoInteractions(kafkaAdminService);
    }

    @Test
    @DisplayName("POST /api/kafka-admin/topics traduce TopicExistsException a 409 Conflict")
    void createExistingTopicReturns409() throws Exception {
        doThrow(new ExecutionException(new TopicExistsException("Ya existe")))
                .when(kafkaAdminService).createTopic(any());

        TopicAdminRequestDTO req = new TopicAdminRequestDTO();
        req.setName("pedidos360.ordenes.eventos");

        mockMvc.perform(post("/api/kafka-admin/topics")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isConflict());
    }

    @Test
    @DisplayName("GET /api/kafka-admin/topics lista tópicos con 200 OK")
    void listTopicsReturns200() throws Exception {
        when(kafkaAdminService.listTopics(false))
                .thenReturn(List.of(Map.of("name", "pedidos360.ordenes.eventos", "partitions", 3)));

        mockMvc.perform(get("/api/kafka-admin/topics"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].name").value("pedidos360.ordenes.eventos"));
    }

    @Test
    @DisplayName("PATCH /api/kafka-admin/topics/{name}/config actualiza retención y devuelve 200 OK")
    void updateTopicConfigReturns200() throws Exception {
        TopicConfigUpdateRequestDTO req = new TopicConfigUpdateRequestDTO();
        req.setRetentionMs(86400000L);
        req.setCleanupPolicy("compact,delete");

        when(kafkaAdminService.updateTopicConfig(eq("pedidos360.inventario.eventos"), any()))
                .thenReturn(Map.of("name", "pedidos360.inventario.eventos"));

        mockMvc.perform(patch("/api/kafka-admin/topics/pedidos360.inventario.eventos/config")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.mensaje").exists());
    }

    @Test
    @DisplayName("DELETE /api/kafka-admin/topics/{name} inexistente devuelve 404 Not Found")
    void deleteUnknownTopicReturns404() throws Exception {
        doThrow(new ExecutionException(new UnknownTopicOrPartitionException("No existe")))
                .when(kafkaAdminService).deleteTopic("no.existe");

        mockMvc.perform(delete("/api/kafka-admin/topics/no.existe"))
                .andExpect(status().isNotFound());
    }

    @Test
    @DisplayName("GET /api/kafka-admin/consumer-groups/{groupId} devuelve lag e integrantes")
    void inspectConsumerGroupReturns200() throws Exception {
        when(kafkaAdminService.inspectConsumerGroup("pedidos360-ordenes-analitica-group"))
                .thenReturn(Map.of("groupId", "pedidos360-ordenes-analitica-group", "totalLag", 0));

        mockMvc.perform(get("/api/kafka-admin/consumer-groups/pedidos360-ordenes-analitica-group"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.groupId").value("pedidos360-ordenes-analitica-group"))
                .andExpect(jsonPath("$.totalLag").value(0));
    }

    @Test
    @DisplayName("Broker Kafka caído (TimeoutException) devuelve 503 Service Unavailable")
    void brokerTimeoutReturns503() throws Exception {
        when(kafkaAdminService.listTopics(false))
                .thenThrow(new ExecutionException(new TimeoutException("Timed out")));

        mockMvc.perform(get("/api/kafka-admin/topics"))
                .andExpect(status().isServiceUnavailable());
    }
}
