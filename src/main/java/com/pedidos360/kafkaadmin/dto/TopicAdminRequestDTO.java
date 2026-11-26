package com.pedidos360.kafkaadmin.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.util.Map;

/**
 * DTO validado para la creación de un tópico en Apache Kafka con gobernanza explícita
 * de particiones, factor de replicación, tiempo de retención y cleanup.policy.
 */
public class TopicAdminRequestDTO {

    @NotBlank(message = "El nombre del tópico es obligatorio y no puede estar vacío")
    @Size(max = 249, message = "El nombre del tópico no puede superar los 249 caracteres")
    @Pattern(regexp = "^(?!__)[a-zA-Z0-9._-]+$",
            message = "El nombre del tópico solo admite letras, números, '.', '_', '-' y no puede iniciar con '__'")
    private String name;

    @Min(value = 1, message = "El número de particiones debe ser al menos 1")
    @Max(value = 64, message = "El número de particiones no puede exceder 64")
    private int partitions = 3;

    @Min(value = 1, message = "El factor de replicación debe ser al menos 1")
    @Max(value = 10, message = "El factor de replicación no puede exceder 10")
    private short replicationFactor = 1;

    @Min(value = 1000, message = "El tiempo de retención (retentionMs) debe ser al menos 1000 ms")
    private Long retentionMs = 604800000L;

    @Pattern(regexp = "^(delete|compact|compact,delete)$",
            message = "cleanupPolicy debe ser 'delete', 'compact' o 'compact,delete'")
    private String cleanupPolicy = "delete";

    private Map<String, String> configs;

    public TopicAdminRequestDTO() {
    }

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public int getPartitions() { return partitions; }
    public void setPartitions(int partitions) { this.partitions = partitions; }
    public short getReplicationFactor() { return replicationFactor; }
    public void setReplicationFactor(short replicationFactor) { this.replicationFactor = replicationFactor; }
    public Long getRetentionMs() { return retentionMs; }
    public void setRetentionMs(Long retentionMs) { this.retentionMs = retentionMs; }
    public String getCleanupPolicy() { return cleanupPolicy; }
    public void setCleanupPolicy(String cleanupPolicy) { this.cleanupPolicy = cleanupPolicy; }
    public Map<String, String> getConfigs() { return configs; }
    public void setConfigs(Map<String, String> configs) { this.configs = configs; }
}
