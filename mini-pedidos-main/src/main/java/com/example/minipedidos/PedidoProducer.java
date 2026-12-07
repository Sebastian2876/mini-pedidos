package com.example.minipedidos;

import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

@Service
public class PedidoProducer {

    private final RabbitTemplate rabbitTemplate;

    public PedidoProducer(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    public void enviarPedido(Pedido pedido) {
        rabbitTemplate.convertAndSend(
                RabbitMQConfig.DIRECT_EXCHANGE_PEDIDOS,
                RabbitMQConfig.ROUTING_KEY_PEDIDO,
                pedido
        );

        System.out.println("Pedido enviado a RabbitMQ exchange '"
                + RabbitMQConfig.DIRECT_EXCHANGE_PEDIDOS
                + "' con routing key '"
                + RabbitMQConfig.ROUTING_KEY_PEDIDO
                + "': " + pedido);
    }
}