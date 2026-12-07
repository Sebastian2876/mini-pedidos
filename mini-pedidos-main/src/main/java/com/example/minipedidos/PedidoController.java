package com.example.minipedidos;

import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class PedidoController {

    private static final String TOPIC_PEDIDOS = "pedidos.creados.event";

    private final PedidoProducer pedidoProducer;
    private final PedidoSqsProducer pedidoSqsProducer;
    private final KafkaTemplate<String, Pedido> kafkaTemplate;

    public PedidoController(
            PedidoProducer pedidoProducer,
            PedidoSqsProducer pedidoSqsProducer,
            KafkaTemplate<String, Pedido> kafkaTemplate) {

        this.pedidoProducer = pedidoProducer;
        this.pedidoSqsProducer = pedidoSqsProducer;
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping("/pedidos")
    public ResponseEntity<String> crearPedido(@RequestBody Pedido pedido) {

        if (pedido.getId() == null || pedido.getCliente() == null) {
            return ResponseEntity.badRequest()
                    .body("Error: No se pueden procesar pedidos sin ID o sin nombre de Cliente.");
        }

        System.out.println("Pedido recibido por la API: " + pedido);

        // 1. RabbitMQ
        pedidoProducer.enviarPedido(pedido);

        // 2. SQS / ElasticMQ
        pedidoSqsProducer.enviarPedido(pedido);

        // 3. Kafka (tópico, clave y valor)
        String messageKey = String.valueOf(pedido.getId());
        kafkaTemplate.send(TOPIC_PEDIDOS, messageKey, pedido);

        System.out.println(">>> EVENTO PUBLICADO EN KAFKA (Tópico: " + TOPIC_PEDIDOS + ", Clave: " + messageKey + ")");

        return ResponseEntity.ok("Pedido enviado correctamente a RabbitMQ, SQS y Kafka");
    }
}