package com.example.minipedidos.kafka;

import com.example.minipedidos.Pedido;
import com.example.minipedidos.service.PedidoEventoService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PedidoKafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(PedidoKafkaConsumer.class);
    private static final String TOPIC = "pedidos.creados.event";

    private final PedidoEventoService servicio;
    private final PedidoEstadoProducer estadoProducer;

    public PedidoKafkaConsumer(PedidoEventoService servicio, PedidoEstadoProducer estadoProducer) {
        this.servicio = servicio;
        this.estadoProducer = estadoProducer;
    }

    // Grupo 1: descuenta inventario y publica el nuevo estado del pedido
    @KafkaListener(topics = TOPIC, groupId = "inventario-group")
    public void inventario(ConsumerRecord<String, Pedido> record) {
        log.info("[inventario-group] partición={} offset={} key={}",
                record.partition(), record.offset(), record.key());
        Pedido pedido = record.value();
        servicio.descontarInventario(pedido);
        estadoProducer.publicar(pedido.getId(), "INVENTARIO_DESCONTADO", "inventario-group");
    }

    // Grupo 2: notifica al cliente
    @KafkaListener(topics = TOPIC, groupId = "notificaciones-group")
    public void notificaciones(ConsumerRecord<String, Pedido> record) {
        log.info("[notificaciones-group] partición={} offset={} key={}",
                record.partition(), record.offset(), record.key());
        servicio.notificarCliente(record.value());
    }
}