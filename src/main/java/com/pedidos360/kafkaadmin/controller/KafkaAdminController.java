package com.pedidos360.kafkaadmin.controller;

import com.pedidos360.kafkaadmin.dto.TopicAdminRequestDTO;
import com.pedidos360.kafkaadmin.dto.TopicConfigUpdateRequestDTO;
import com.pedidos360.kafkaadmin.service.KafkaAdminService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/**
 * API REST de administración replicable de Apache Kafka (tópicos, configuraciones y consumer groups).
 */
@Validated
@RestController
@RequestMapping("/api/kafka-admin")
@Tag(name = "Kafka Admin", description = "Gestión de tópicos, parámetros de gobernanza e inspección de Consumer Groups")
public class KafkaAdminController {

    private final KafkaAdminService kafkaAdminService;

    public KafkaAdminController(KafkaAdminService kafkaAdminService) {
        this.kafkaAdminService = kafkaAdminService;
    }

    @Operation(summary = "Listar tópicos y parámetros principales")
    @GetMapping("/topics")
    public ResponseEntity<List<Map<String, Object>>> listTopics(
            @RequestParam(name = "includeInternal", defaultValue = "false") boolean includeInternal)
            throws ExecutionException, InterruptedException {
        return ResponseEntity.ok(kafkaAdminService.listTopics(includeInternal));
    }

    @Operation(summary = "Describir detalle de particiones y configuraciones de un tópico")
    @GetMapping("/topics/{name}")
    public ResponseEntity<Map<String, Object>> describeTopic(@PathVariable("name") @NotBlank String name)
            throws ExecutionException, InterruptedException {
        return ResponseEntity.ok(kafkaAdminService.describeTopic(name));
    }

    @Operation(summary = "Crear un nuevo tópico con retención, cleanup.policy, particiones y réplicas")
    @PostMapping("/topics")
    public ResponseEntity<Map<String, Object>> createTopic(@Valid @RequestBody TopicAdminRequestDTO request)
            throws ExecutionException, InterruptedException {
        kafkaAdminService.createTopic(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(Map.of(
                "mensaje", "Tópico creado correctamente",
                "topico", request.getName().trim(),
                "partitions", request.getPartitions(),
                "cleanupPolicy", request.getCleanupPolicy()
        ));
    }

    @Operation(summary = "Actualizar configuraciones dinámicas o incrementar particiones de un tópico")
    @RequestMapping(value = "/topics/{name}/config", method = {RequestMethod.PATCH, RequestMethod.PUT})
    public ResponseEntity<Map<String, Object>> updateTopicConfig(
            @PathVariable("name") @NotBlank String name,
            @Valid @RequestBody TopicConfigUpdateRequestDTO request)
            throws ExecutionException, InterruptedException {
        Map<String, Object> updated = kafkaAdminService.updateTopicConfig(name, request);
        return ResponseEntity.ok(Map.of(
                "mensaje", "Configuración del tópico actualizada correctamente",
                "detalle", updated
        ));
    }

    @Operation(summary = "Eliminar un tópico por nombre")
    @DeleteMapping("/topics/{name}")
    public ResponseEntity<Map<String, String>> deleteTopic(@PathVariable("name") @NotBlank String name)
            throws ExecutionException, InterruptedException {
        kafkaAdminService.deleteTopic(name);
        return ResponseEntity.ok(Map.of(
                "mensaje", "Tópico eliminado correctamente",
                "topico", name.trim()
        ));
    }

    @Operation(summary = "Listar todos los Consumer Groups activos o registrados")
    @GetMapping("/consumer-groups")
    public ResponseEntity<List<Map<String, Object>>> listConsumerGroups()
            throws ExecutionException, InterruptedException {
        return ResponseEntity.ok(kafkaAdminService.listConsumerGroups());
    }

    @Operation(summary = "Inspeccionar miembros, particiones asignadas, offsets y lag de un Consumer Group")
    @GetMapping("/consumer-groups/{groupId}")
    public ResponseEntity<Map<String, Object>> inspectConsumerGroup(
            @PathVariable("groupId") @NotBlank String groupId)
            throws ExecutionException, InterruptedException {
        return ResponseEntity.ok(kafkaAdminService.inspectConsumerGroup(groupId));
    }
}
