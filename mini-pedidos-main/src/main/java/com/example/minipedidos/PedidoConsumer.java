package com.example.minipedidos;

import com.rabbitmq.client.Channel;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Service;

import java.io.IOException;

@Service
public class PedidoConsumer {

    @RabbitListener(queues = RabbitMQConfig.PEDIDOS_QUEUE, concurrency = "2")
    public void procesarPedido(
            Pedido pedido,
            Channel channel,
            Message message) throws IOException {

        long deliveryTag = message.getMessageProperties().getDeliveryTag();

        try {
            System.out.println("==============================");
            System.out.println("Consumidor RMQ: " + Thread.currentThread().getName());
            System.out.println("CONSUMIDOR RABBITMQ - Pedido recibido");
            System.out.println("ID: " + pedido.getId());
            System.out.println("Producto: " + pedido.getProducto());
            System.out.println("Cantidad: " + pedido.getCantidad());
            System.out.println("Cliente: " + pedido.getCliente());

            if (pedido == null || pedido.getCantidad() == null || pedido.getCantidad() <= 0) {
                throw new IllegalArgumentException("Cantidad invalida: debe ser mayor que cero");
            }

            channel.basicAck(deliveryTag, false);

            System.out.println("Pedido procesado correctamente");
            System.out.println("ACK enviado correctamente");
            System.out.println("==============================");

        } catch (IllegalArgumentException e) {
            System.err.println("Pedido rechazado por validacion: " + e.getMessage());
            channel.basicNack(deliveryTag, false, false);
            System.err.println("NACK enviado. Requeue = false -> enviado a DLX/DLQ");

        } catch (Exception e) {
            System.err.println("Error inesperado procesando pedido: " + e.getMessage());
            channel.basicNack(deliveryTag, false, false);
            System.err.println("NACK enviado. Requeue = false -> enviado a DLX/DLQ");
        }
    }

    @RabbitListener(queues = RabbitMQConfig.DLQ_PEDIDOS)
    public void consumirPedidosDlq(
            Pedido pedido,
            Channel channel,
            Message message) throws IOException {

        long deliveryTag = message.getMessageProperties().getDeliveryTag();
        System.err.println("==========================================");
        System.err.println("[DLQ PEDIDOS] Mensaje recibido en cola muerta");
        System.err.println("[DLQ PEDIDOS] Pedido: " + pedido);
        System.err.println("==========================================");
        channel.basicAck(deliveryTag, false);
    }
}