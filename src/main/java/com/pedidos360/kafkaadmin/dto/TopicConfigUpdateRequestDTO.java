package com.pedidos360.kafkaadmin.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Pattern;

import java.util.Map;

/**
 * DTO validado para actualizar configuraciones dinámicas de un tópico existente
 * (retention.ms, cleanup.policy, incremento de particiones o propiedades adicionales).
 */
public class TopicConfigUpdateRequestDTO {

    @Min(value = 1000, message = "El tiempo de retención (retentionMs) debe ser al menos 1000 ms")
    private Long retentionMs;

    @Pattern(regexp = "^(delete|compact|compact,delete)$",
            message = "cleanupPolicy debe ser 'delete', 'compact' o 'compact,delete'")
    private String cleanupPolicy;

    @Min(value = 1, message = "El total de particiones debe ser al menos 1")
    @Max(value = 64, message = "El total de particiones no puede exceder 64")
    private Integer partitions;

    private Map<String, String> configs;

    public TopicConfigUpdateRequestDTO() {
    }

    public Long getRetentionMs() { return retentionMs; }
    public void setRetentionMs(Long retentionMs) { this.retentionMs = retentionMs; }
    public String getCleanupPolicy() { return cleanupPolicy; }
    public void setCleanupPolicy(String cleanupPolicy) { this.cleanupPolicy = cleanupPolicy; }
    public Integer getPartitions() { return partitions; }
    public void setPartitions(Integer partitions) { this.partitions = partitions; }
    public Map<String, String> getConfigs() { return configs; }
    public void setConfigs(Map<String, String> configs) { this.configs = configs; }
}
