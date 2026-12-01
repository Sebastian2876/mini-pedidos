package com.example.minipedidos.kafka;

import com.example.minipedidos.dto.PedidoEstadoEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;

@Component
public class PedidoEstadoProducer {

    private static final Logger log = LoggerFactory.getLogger(PedidoEstadoProducer.class);
    public static final String TOPIC = "pedidos.estado.event";

    private final KafkaTemplate<String, PedidoEstadoEvent> kafkaTemplate;

    public PedidoEstadoProducer(KafkaTemplate<String, PedidoEstadoEvent> estadoKafkaTemplate) {
        this.kafkaTemplate = estadoKafkaTemplate;
    }

    public void publicar(Long pedidoId, String estado, String origen) {
        PedidoEstadoEvent evento =
                new PedidoEstadoEvent(pedidoId, estado, origen, Instant.now().toString());

        // La clave es el id del pedido: todos los estados de un pedido van a la misma partición
        kafkaTemplate.send(TOPIC, String.valueOf(pedidoId), evento)
                .whenComplete((resultado, error) -> {
                    if (error != null) {
                        log.error("[ESTADO] No se pudo publicar el estado del pedido {}", pedidoId, error);
                    } else {
                        log.info("[ESTADO] Publicado {} del pedido {} (partición={}, offset={})",
                                estado, pedidoId,
                                resultado.getRecordMetadata().partition(),
                                resultado.getRecordMetadata().offset());
                    }
                });
    }
}