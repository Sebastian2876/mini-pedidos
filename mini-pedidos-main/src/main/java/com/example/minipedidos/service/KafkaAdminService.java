package com.example.minipedidos.service;

import com.example.minipedidos.dto.TopicRequestDto;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class KafkaAdminService {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);

    private final AdminClient admin;

    public KafkaAdminService(KafkaAdmin kafkaAdmin) {
        // Reutiliza los brokers definidos en KafkaConfig
        this.admin = AdminClient.create(kafkaAdmin.getConfigurationProperties());
    }

    @PreDestroy
    public void cerrar() {
        admin.close();
    }

    // ================= TÓPICOS =================

    public void createTopic(TopicRequestDto req) {
        NewTopic topic = new NewTopic(req.getName(), req.getPartitions(), req.getReplicationFactor())
                .configs(req.getConfigs());
        await(admin.createTopics(List.of(topic)).all(), req.getName());
        log.info("[KAFKA-ADMIN] Tópico creado: {} ({} particiones, {} réplicas)",
                req.getName(), req.getPartitions(), req.getReplicationFactor());
    }

    public List<String> listTopics() {
        Set<String> nombres = await(admin.listTopics().names(), "topics");
        return nombres.stream().sorted().toList();
    }

    public Map<String, Object> describeTopic(String name) {
        Map<String, TopicDescription> desc =
                await(admin.describeTopics(List.of(name)).allTopicNames(), name);
        TopicDescription td = desc.get(name);

        List<Map<String, Object>> particiones = new ArrayList<>();
        td.partitions().forEach(p -> {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("partition", p.partition());
            m.put("leader", p.leader() != null ? p.leader().id() : null);
            m.put("replicas", p.replicas().stream().map(n -> n.id()).toList());
            m.put("isr", p.isr().stream().map(n -> n.id()).toList());
            particiones.add(m);
        });

        Map<String, Object> resultado = new LinkedHashMap<>();
        resultado.put("name", name);
        resultado.put("partitions", particiones);
        resultado.put("configs", topicConfigs(name));
        return resultado;
    }

    // Solo las configuraciones personalizadas del tópico (retention.ms, cleanup.policy, etc.)
    public Map<String, String> topicConfigs(String name) {
        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, name);
        Config config = await(admin.describeConfigs(List.of(recurso)).all(), name).get(recurso);

        Map<String, String> resultado = new TreeMap<>();
        config.entries().stream()
                .filter(e -> e.source() == ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG)
                .forEach(e -> resultado.put(e.name(), e.value()));
        return resultado;
    }

    public void updateTopicConfig(String name, Map<String, String> configs) {
        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, name);
        List<AlterConfigOp> ops = configs.entrySet().stream()
                .map(e -> new AlterConfigOp(new ConfigEntry(e.getKey(), e.getValue()), AlterConfigOp.OpType.SET))
                .toList();
        await(admin.incrementalAlterConfigs(Map.of(recurso, ops)).all(), name);
        log.info("[KAFKA-ADMIN] Configuración actualizada en {}: {}", name, configs);
    }

    // Kafka solo permite aumentar particiones, nunca reducirlas
    public void increasePartitions(String name, int total) {
        await(admin.createPartitions(Map.of(name, NewPartitions.increaseTo(total))).all(), name);
        log.info("[KAFKA-ADMIN] Particiones de {} aumentadas a {}", name, total);
    }

    public void deleteTopic(String name) {
        if (name.startsWith("__")) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "No se pueden eliminar tópicos internos");
        }
        await(admin.deleteTopics(List.of(name)).all(), name);
        log.info("[KAFKA-ADMIN] Tópico eliminado: {}", name);
    }

    // ================= CONSUMER GROUPS =================

    public List<Map<String, String>> listGroups() {
        Collection<ConsumerGroupListing> grupos = await(admin.listConsumerGroups().all(), "groups");
        return grupos.stream()
                .map(g -> Map.of("groupId", g.groupId()))
                .sorted(Comparator.comparing(m -> m.get("groupId")))
                .toList();
    }

    public Map<String, Object> describeGroup(String groupId) {
        Map<String, ConsumerGroupDescription> desc =
                await(admin.describeConsumerGroups(List.of(groupId)).all(), groupId);
        ConsumerGroupDescription gd = desc.get(groupId);

        List<Map<String, Object>> miembros = new ArrayList<>();
        gd.members().forEach(m -> {
            Map<String, Object> x = new LinkedHashMap<>();
            x.put("consumerId", m.consumerId());
            x.put("clientId", m.clientId());
            x.put("host", m.host());
            x.put("partitions", m.assignment().topicPartitions().stream()
                    .map(tp -> tp.topic() + "-" + tp.partition()).sorted().toList());
            miembros.add(x);
        });

        // Lag = último offset del tópico - offset confirmado por el grupo
        Map<TopicPartition, OffsetAndMetadata> confirmados =
                await(admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata(), groupId);

        Map<TopicPartition, OffsetSpec> consulta = new HashMap<>();
        confirmados.keySet().forEach(tp -> consulta.put(tp, OffsetSpec.latest()));
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> finales =
                consulta.isEmpty() ? Map.of() : await(admin.listOffsets(consulta).all(), groupId);

        List<Map<String, Object>> offsets = new ArrayList<>();
        long lagTotal = 0;
        List<TopicPartition> ordenadas = new ArrayList<>(confirmados.keySet());
        ordenadas.sort(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition));
        for (TopicPartition tp : ordenadas) {
            long actual = confirmados.get(tp).offset();
            long fin = finales.get(tp).offset();
            long lag = Math.max(0, fin - actual);
            lagTotal += lag;

            Map<String, Object> o = new LinkedHashMap<>();
            o.put("topic", tp.topic());
            o.put("partition", tp.partition());
            o.put("currentOffset", actual);
            o.put("endOffset", fin);
            o.put("lag", lag);
            offsets.add(o);
        }

        Map<String, Object> resultado = new LinkedHashMap<>();
        resultado.put("groupId", groupId);
        // Si state() no compila en tu versión del cliente, cámbialo por groupState()
        resultado.put("state", String.valueOf(gd.state()));
        resultado.put("members", miembros);
        resultado.put("offsets", offsets);
        resultado.put("totalLag", lagTotal);
        return resultado;
    }

    // ================= UTILIDADES =================

    // Espera el resultado de Kafka y traduce los errores a códigos HTTP
    private <T> T await(KafkaFuture<T> future, String recurso) {
        try {
            return future.get(15, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            Throwable causa = e.getCause();
            log.warn("[KAFKA-ADMIN] Error con '{}': {}", recurso, causa.toString());
            if (causa instanceof TopicExistsException) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, "El tópico ya existe: " + recurso);
            }
            if (causa instanceof UnknownTopicOrPartitionException) {
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Tópico no encontrado: " + recurso);
            }
            if (causa instanceof GroupIdNotFoundException) {
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Grupo no encontrado: " + recurso);
            }
            if (causa instanceof InvalidTopicException || causa instanceof InvalidPartitionsException
                    || causa instanceof InvalidReplicationFactorException
                    || causa instanceof InvalidConfigurationException) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, causa.getMessage());
            }
            throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR, causa.getMessage());
        } catch (TimeoutException e) {
            throw new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT, "Kafka no respondió a tiempo");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR, "Operación interrumpida");
        }
    }
}