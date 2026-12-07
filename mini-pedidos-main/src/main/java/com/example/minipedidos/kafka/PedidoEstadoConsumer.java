package com.example.minipedidos.kafka;

import com.example.minipedidos.dto.PedidoEstadoEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PedidoEstadoConsumer {

    private static final Logger log = LoggerFactory.getLogger(PedidoEstadoConsumer.class);

    @KafkaListener(
            topics = PedidoEstadoProducer.TOPIC,
            groupId = "estado-group",
            containerFactory = "estadoListenerContainerFactory")
    public void estado(ConsumerRecord<String, PedidoEstadoEvent> record) {
        PedidoEstadoEvent evento = record.value();
        log.info("[estado-group] partición={} offset={} key={}",
                record.partition(), record.offset(), record.key());
        log.info("[ESTADO] Pedido {} -> {} (origen: {}, {})",
                evento.getPedidoId(), evento.getEstado(), evento.getOrigen(), evento.getTimestamp());
    }
}