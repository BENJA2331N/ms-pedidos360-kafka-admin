package com.pedidos360.kafkaadmin.service;

import com.pedidos360.kafkaadmin.dto.TopicAdminRequestDTO;
import com.pedidos360.kafkaadmin.dto.TopicConfigUpdateRequestDTO;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

/**
 * Servicio encapsulado de administración y gobernanza de Apache Kafka.
 * Permite crear, listar, describir, actualizar y eliminar tópicos, además de
 * inspeccionar grupos de consumidores (miembros, particiones asignadas, offsets y lag).
 */
@Service
public class KafkaAdminService {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);

    private final AdminClient adminClient;

    public KafkaAdminService(AdminClient adminClient) {
        this.adminClient = adminClient;
    }

    public List<Map<String, Object>> listTopics(boolean includeInternal) throws ExecutionException, InterruptedException {
        ListTopicsOptions options = new ListTopicsOptions().listInternal(includeInternal);
        Collection<TopicListing> listings = adminClient.listTopics(options).listings().get();
        if (listings.isEmpty()) {
            return List.of();
        }

        Set<String> names = listings.stream().map(TopicListing::name).collect(Collectors.toSet());
        Map<String, TopicDescription> descriptions = adminClient.describeTopics(names).allTopicNames().get();

        List<ConfigResource> resources = names.stream()
                .map(n -> new ConfigResource(ConfigResource.Type.TOPIC, n))
                .toList();
        Map<ConfigResource, Config> configsMap = adminClient.describeConfigs(resources).all().get();

        List<Map<String, Object>> result = new ArrayList<>();
        for (TopicListing listing : listings.stream().sorted(Comparator.comparing(TopicListing::name)).toList()) {
            TopicDescription desc = descriptions.get(listing.name());
            Config cfg = configsMap.get(new ConfigResource(ConfigResource.Type.TOPIC, listing.name()));

            Map<String, Object> item = new LinkedHashMap<>();
            item.put("name", listing.name());
            item.put("internal", listing.isInternal());
            item.put("partitions", desc != null ? desc.partitions().size() : 0);
            item.put("replicationFactor", (desc != null && !desc.partitions().isEmpty())
                    ? desc.partitions().get(0).replicas().size() : 0);
            item.put("retentionMs", getConfigValue(cfg, TopicConfig.RETENTION_MS_CONFIG));
            item.put("cleanupPolicy", getConfigValue(cfg, TopicConfig.CLEANUP_POLICY_CONFIG));
            result.add(item);
        }
        return result;
    }

    public Map<String, Object> describeTopic(String rawName) throws ExecutionException, InterruptedException {
        String name = rawName.trim();
        TopicDescription desc = adminClient.describeTopics(List.of(name)).allTopicNames().get().get(name);
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, name);
        Config cfg = adminClient.describeConfigs(List.of(resource)).all().get().get(resource);

        List<Map<String, Object>> partitionsInfo = desc.partitions().stream().map(p -> {
            Map<String, Object> pm = new LinkedHashMap<>();
            pm.put("partition", p.partition());
            pm.put("leader", p.leader() != null ? p.leader().id() : -1);
            pm.put("replicas", p.replicas().stream().map(n -> n.id()).toList());
            pm.put("isr", p.isr().stream().map(n -> n.id()).toList());
            return pm;
        }).toList();

        Map<String, String> nonDefaultConfigs = new LinkedHashMap<>();
        if (cfg != null) {
            for (ConfigEntry entry : cfg.entries()) {
                if (!entry.isDefault() || TopicConfig.RETENTION_MS_CONFIG.equals(entry.name())
                        || TopicConfig.CLEANUP_POLICY_CONFIG.equals(entry.name())) {
                    nonDefaultConfigs.put(entry.name(), entry.value());
                }
            }
        }

        Map<String, Object> detail = new LinkedHashMap<>();
        detail.put("name", desc.name());
        detail.put("internal", desc.isInternal());
        detail.put("partitionsCount", desc.partitions().size());
        detail.put("partitions", partitionsInfo);
        detail.put("configs", nonDefaultConfigs);
        return detail;
    }

    public void createTopic(TopicAdminRequestDTO dto) throws ExecutionException, InterruptedException {
        String name = dto.getName().trim();
        Map<String, String> topicConfigs = new HashMap<>();
        if (dto.getConfigs() != null) {
            topicConfigs.putAll(dto.getConfigs());
        }
        if (dto.getRetentionMs() != null) {
            topicConfigs.put(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(dto.getRetentionMs()));
        }
        if (dto.getCleanupPolicy() != null && !dto.getCleanupPolicy().isBlank()) {
            topicConfigs.put(TopicConfig.CLEANUP_POLICY_CONFIG, dto.getCleanupPolicy().trim());
        }

        NewTopic newTopic = new NewTopic(name, dto.getPartitions(), dto.getReplicationFactor())
                .configs(topicConfigs);
        adminClient.createTopics(List.of(newTopic)).all().get();
        log.info("Tópico creado: {} (partitions={}, rf={}, configs={})",
                name, dto.getPartitions(), dto.getReplicationFactor(), topicConfigs);
    }

    public Map<String, Object> updateTopicConfig(String rawName, TopicConfigUpdateRequestDTO dto)
            throws ExecutionException, InterruptedException {
        String name = rawName.trim();
        List<AlterConfigOp> ops = new ArrayList<>();

        if (dto.getRetentionMs() != null) {
            ops.add(new AlterConfigOp(
                    new ConfigEntry(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(dto.getRetentionMs())),
                    AlterConfigOp.OpType.SET));
        }
        if (dto.getCleanupPolicy() != null && !dto.getCleanupPolicy().isBlank()) {
            ops.add(new AlterConfigOp(
                    new ConfigEntry(TopicConfig.CLEANUP_POLICY_CONFIG, dto.getCleanupPolicy().trim()),
                    AlterConfigOp.OpType.SET));
        }
        if (dto.getConfigs() != null) {
            dto.getConfigs().forEach((k, v) -> {
                if (k != null && !k.isBlank() && v != null) {
                    ops.add(new AlterConfigOp(new ConfigEntry(k.trim(), v), AlterConfigOp.OpType.SET));
                }
            });
        }

        if (ops.isEmpty() && dto.getPartitions() == null) {
            throw new IllegalArgumentException("Debe indicar al menos una configuración o número de particiones a modificar");
        }

        if (!ops.isEmpty()) {
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, name);
            adminClient.incrementalAlterConfigs(Map.of(resource, ops)).all().get();
            log.info("Configuraciones actualizadas en tópico {}: {} cambios aplicados", name, ops.size());
        }

        if (dto.getPartitions() != null) {
            TopicDescription current = adminClient.describeTopics(List.of(name)).allTopicNames().get().get(name);
            int currentCount = current.partitions().size();
            if (dto.getPartitions() > currentCount) {
                adminClient.createPartitions(Map.of(name, NewPartitions.increaseTo(dto.getPartitions()))).all().get();
                log.info("Particiones incrementadas en tópico {}: {} -> {}", name, currentCount, dto.getPartitions());
            } else if (dto.getPartitions() < currentCount) {
                throw new IllegalArgumentException(
                        "Kafka no permite reducir particiones de un tópico existente (actual=" + currentCount + ")");
            }
        }

        return describeTopic(name);
    }

    public void deleteTopic(String rawName) throws ExecutionException, InterruptedException {
        String name = rawName.trim();
        adminClient.deleteTopics(List.of(name)).all().get();
        log.info("Tópico eliminado: {}", name);
    }

    public List<Map<String, Object>> listConsumerGroups() throws ExecutionException, InterruptedException {
        Collection<ConsumerGroupListing> groups = adminClient.listConsumerGroups().all().get();
        return groups.stream()
                .sorted(Comparator.comparing(ConsumerGroupListing::groupId))
                .map(g -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("groupId", g.groupId());
                    m.put("state", g.state().map(Enum::name).orElse("UNKNOWN"));
                    m.put("simpleConsumerGroup", g.isSimpleConsumerGroup());
                    return m;
                })
                .toList();
    }

    public Map<String, Object> inspectConsumerGroup(String rawGroupId) throws ExecutionException, InterruptedException {
        String groupId = rawGroupId.trim();
        ConsumerGroupDescription desc = adminClient.describeConsumerGroups(List.of(groupId))
                .all().get().get(groupId);

        Map<TopicPartition, OffsetAndMetadata> committedOffsets = adminClient
                .listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata()
                .get();

        Map<TopicPartition, OffsetSpec> latestSpecs = new HashMap<>();
        for (TopicPartition tp : committedOffsets.keySet()) {
            latestSpecs.put(tp, OffsetSpec.latest());
        }

        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsets = latestSpecs.isEmpty()
                ? Map.of()
                : adminClient.listOffsets(latestSpecs).all().get();

        long totalLag = 0L;
        List<Map<String, Object>> offsetsList = new ArrayList<>();
        for (TopicPartition tp : committedOffsets.keySet().stream()
                .sorted(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition))
                .toList()) {
            OffsetAndMetadata committed = committedOffsets.get(tp);
            long currentOffset = committed != null ? committed.offset() : 0L;
            long logEndOffset = endOffsets.containsKey(tp) ? endOffsets.get(tp).offset() : currentOffset;
            long lag = Math.max(0L, logEndOffset - currentOffset);
            totalLag += lag;

            Map<String, Object> row = new LinkedHashMap<>();
            row.put("topic", tp.topic());
            row.put("partition", tp.partition());
            row.put("currentOffset", currentOffset);
            row.put("logEndOffset", logEndOffset);
            row.put("lag", lag);
            offsetsList.add(row);
        }

        List<Map<String, Object>> members = new ArrayList<>();
        if (desc != null) {
            for (MemberDescription member : desc.members()) {
                Map<String, Object> mm = new LinkedHashMap<>();
                mm.put("memberId", member.consumerId());
                mm.put("clientId", member.clientId());
                mm.put("host", member.host());
                mm.put("partitions", member.assignment().topicPartitions().stream()
                        .map(tp -> tp.topic() + "-" + tp.partition())
                        .sorted()
                        .toList());
                members.add(mm);
            }
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("groupId", groupId);
        result.put("state", desc != null ? desc.state().name() : "UNKNOWN");
        result.put("coordinator", (desc != null && desc.coordinator() != null)
                ? desc.coordinator().host() + ":" + desc.coordinator().port() : "N/A");
        result.put("membersCount", members.size());
        result.put("totalLag", totalLag);
        result.put("members", members);
        result.put("offsets", offsetsList);
        return result;
    }

    private String getConfigValue(Config cfg, String key) {
        if (cfg == null || cfg.get(key) == null) {
            return null;
        }
        return cfg.get(key).value();
    }
}
