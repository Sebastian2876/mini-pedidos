package com.example.minipedidos;

import com.example.minipedidos.dto.TopicRequestDto;
import com.example.minipedidos.service.KafkaAdminService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/admin/kafka")
public class KafkaAdminController {

    private final KafkaAdminService kafkaAdminService;

    public KafkaAdminController(KafkaAdminService kafkaAdminService) {
        this.kafkaAdminService = kafkaAdminService;
    }

    @PostMapping("/topics")
    public ResponseEntity<?> createTopic(@Valid @RequestBody TopicRequestDto request) {
        kafkaAdminService.createTopic(request);
        Map<String, Object> response = new HashMap<>();
        response.put("message", "Tópico creado exitosamente");
        response.put("topic", request.getName());
        response.put("partitions", request.getPartitions());
        response.put("replicationFactor", request.getReplicationFactor());
        return ResponseEntity.status(HttpStatus.CREATED).body(response);
    }

    @GetMapping("/topics")
    public ResponseEntity<?> listTopics() {
        return ResponseEntity.ok(kafkaAdminService.listTopics());
    }

    @GetMapping("/topics/{name}")
    public ResponseEntity<?> describeTopic(@PathVariable("name") String name) {
        return ResponseEntity.ok(kafkaAdminService.describeTopic(name));
    }

    @PutMapping("/topics/{name}/config")
    public ResponseEntity<?> updateConfig(@PathVariable("name") String name,
                                          @RequestBody Map<String, String> configs) {
        kafkaAdminService.updateTopicConfig(name, configs);
        Map<String, Object> response = new HashMap<>();
        response.put("message", "Configuración actualizada");
        response.put("topic", name);
        response.put("configs", kafkaAdminService.topicConfigs(name));
        return ResponseEntity.ok(response);
    }

    @PutMapping("/topics/{name}/partitions")
    public ResponseEntity<?> increasePartitions(@PathVariable("name") String name,
                                                @RequestBody Map<String, Integer> body) {
        Integer total = body.get("partitions");
        if (total == null || total < 1) {
            return ResponseEntity.badRequest().body(Map.of("error", "Debe indicar 'partitions' (mínimo 1)"));
        }
        kafkaAdminService.increasePartitions(name, total);
        return ResponseEntity.ok(Map.of("message", "Particiones aumentadas", "topic", name, "partitions", total));
    }

    @DeleteMapping("/topics/{name}")
    public ResponseEntity<?> deleteTopic(@PathVariable("name") String name) {
        kafkaAdminService.deleteTopic(name);
        return ResponseEntity.ok(Map.of("message", "Tópico eliminado exitosamente", "topic", name));
    }

    @GetMapping("/groups")
    public ResponseEntity<?> listGroups() {
        return ResponseEntity.ok(kafkaAdminService.listGroups());
    }

    @GetMapping("/groups/{groupId}")
    public ResponseEntity<?> describeGroup(@PathVariable("groupId") String groupId) {
        return ResponseEntity.ok(kafkaAdminService.describeGroup(groupId));
    }
}