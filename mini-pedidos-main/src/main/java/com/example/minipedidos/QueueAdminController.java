package com.example.minipedidos;

import com.example.minipedidos.dto.QueueRequestDto;
import com.example.minipedidos.service.RabbitAdminService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/admin")
public class QueueAdminController {

    private final RabbitAdminService rabbitAdminService;

    public QueueAdminController(RabbitAdminService rabbitAdminService) {
        this.rabbitAdminService = rabbitAdminService;
    }

    // --- COLAS ---
    @PostMapping("/queues")
    public ResponseEntity<?> createQueue(@Valid @RequestBody QueueRequestDto request) {
        try {
            rabbitAdminService.createQueue(request);
            Map<String, String> response = new HashMap<>();
            response.put("message", "Cola creada exitosamente");
            response.put("queue", request.getName());
            return ResponseEntity.status(HttpStatus.CREATED).body(response);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        }
    }

    @DeleteMapping("/queues/{name}")
    public ResponseEntity<?> deleteQueue(@PathVariable("name") String name) {
        try {
            boolean deleted = rabbitAdminService.deleteQueue(name);
            Map<String, String> response = new HashMap<>();
            if (deleted) {
                response.put("message", "Cola eliminada exitosamente");
                response.put("queue", name);
                return ResponseEntity.ok(response);
            }
            response.put("error", "No se pudo encontrar o eliminar la cola");
            response.put("queue", name);
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body(response);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        }
    }

    // --- EXCHANGES ---
    @PostMapping("/exchanges")
    public ResponseEntity<?> createExchange(
            @RequestParam("name") String name,
            @RequestParam("type") String type,
            @RequestParam(value = "durable", defaultValue = "true") boolean durable) {
        try {
            rabbitAdminService.createExchange(name, type, durable);
            return ResponseEntity.status(HttpStatus.CREATED)
                    .body(Map.of("message", "Exchange creado exitosamente", "exchange", name, "type", type));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        }
    }

    @DeleteMapping("/exchanges/{name}")
    public ResponseEntity<?> deleteExchange(@PathVariable("name") String name) {
        try {
            boolean deleted = rabbitAdminService.deleteExchange(name);
            if (deleted) {
                return ResponseEntity.ok(Map.of("message", "Exchange eliminado exitosamente", "exchange", name));
            }
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(Map.of("error", "No se pudo encontrar o eliminar el exchange", "exchange", name));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        }
    }

    // --- BINDINGS ---
    @PostMapping("/bindings")
    public ResponseEntity<?> createBinding(
            @RequestParam("queueName") String queueName,
            @RequestParam("exchangeName") String exchangeName,
            @RequestParam("routingKey") String routingKey) {
        try {
            rabbitAdminService.createBinding(queueName, exchangeName, routingKey);
            return ResponseEntity.status(HttpStatus.CREATED)
                    .body(Map.of("message", "Binding creado exitosamente", "queue", queueName, "exchange", exchangeName, "routingKey", routingKey));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        }
    }

    @DeleteMapping("/bindings")
    public ResponseEntity<?> removeBinding(
            @RequestParam("queueName") String queueName,
            @RequestParam("exchangeName") String exchangeName,
            @RequestParam("routingKey") String routingKey) {
        try {
            rabbitAdminService.removeBinding(queueName, exchangeName, routingKey);
            return ResponseEntity.ok(Map.of("message", "Binding eliminado exitosamente", "queue", queueName, "exchange", exchangeName, "routingKey", routingKey));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        }
    }
}