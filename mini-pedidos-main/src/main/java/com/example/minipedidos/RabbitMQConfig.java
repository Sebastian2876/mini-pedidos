package com.example.minipedidos;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitMQConfig {

    // Colas principales
    public static final String PEDIDOS_QUEUE = "pedidos.cola";
    public static final String NOTIFICACIONES_QUEUE = "notificaciones.cola";
    public static final String FACTURACION_QUEUE = "facturacion.cola";

    // Dead Letter Queues (DLQ)
    public static final String DLQ_PEDIDOS = "pedidos.dlq";
    public static final String DLQ_NOTIFICACIONES = "notificaciones.dlq";
    public static final String DLQ_FACTURACION = "facturacion.dlq";

    // Exchanges y DLX
    public static final String DIRECT_EXCHANGE_PEDIDOS = "pedidos.exchange";
    public static final String TOPIC_EXCHANGE_EVENTOS = "eventos.topic.exchange";
    public static final String DLX_PEDIDOS = "pedidos.dlx";

    // Routing Keys
    public static final String ROUTING_KEY_PEDIDO = "pedidos.nuevo";
    public static final String ROUTING_KEY_NOTIFICACION = "notificacion.*";
    public static final String ROUTING_KEY_FACTURA = "factura.#";
    public static final String ROUTING_KEY_ERROR = "pedidos.error";
    public static final String ROUTING_KEY_NOTIFICACION_ERROR = "notificacion.error";
    public static final String ROUTING_KEY_FACTURA_ERROR = "factura.error";

    // Colas principales conectadas a DLX
    @Bean
    public Queue pedidosQueue() {
        return QueueBuilder.durable(PEDIDOS_QUEUE)
                .deadLetterExchange(DLX_PEDIDOS)
                .deadLetterRoutingKey(ROUTING_KEY_ERROR)
                .build();
    }

    @Bean
    public Queue notificacionesQueue() {
        return QueueBuilder.durable(NOTIFICACIONES_QUEUE)
                .deadLetterExchange(DLX_PEDIDOS)
                .deadLetterRoutingKey(ROUTING_KEY_NOTIFICACION_ERROR)
                .build();
    }

    @Bean
    public Queue facturacionQueue() {
        return QueueBuilder.durable(FACTURACION_QUEUE)
                .deadLetterExchange(DLX_PEDIDOS)
                .deadLetterRoutingKey(ROUTING_KEY_FACTURA_ERROR)
                .build();
    }

    // DLQs
    @Bean
    public Queue pedidosDeadLetterQueue() {
        return QueueBuilder.durable(DLQ_PEDIDOS).build();
    }

    @Bean
    public Queue notificacionesDeadLetterQueue() {
        return QueueBuilder.durable(DLQ_NOTIFICACIONES).build();
    }

    @Bean
    public Queue facturacionDeadLetterQueue() {
        return QueueBuilder.durable(DLQ_FACTURACION).build();
    }

    // Exchanges
    @Bean
    public DirectExchange pedidosDirectExchange() {
        return new DirectExchange(DIRECT_EXCHANGE_PEDIDOS);
    }

    @Bean
    public TopicExchange eventosTopicExchange() {
        return new TopicExchange(TOPIC_EXCHANGE_EVENTOS);
    }

    @Bean
    public DirectExchange pedidosDeadLetterExchange() {
        return new DirectExchange(DLX_PEDIDOS);
    }

    // Bindings principales
    @Bean
    public Binding pedidosBinding() {
        return BindingBuilder.bind(pedidosQueue())
                .to(pedidosDirectExchange())
                .with(ROUTING_KEY_PEDIDO);
    }

    @Bean
    public Binding notificacionesBinding() {
        return BindingBuilder.bind(notificacionesQueue())
                .to(eventosTopicExchange())
                .with(ROUTING_KEY_NOTIFICACION);
    }

    @Bean
    public Binding facturacionBinding() {
        return BindingBuilder.bind(facturacionQueue())
                .to(eventosTopicExchange())
                .with(ROUTING_KEY_FACTURA);
    }

    // Bindings DLQ
    @Bean
    public Binding pedidosDeadLetterBinding() {
        return BindingBuilder.bind(pedidosDeadLetterQueue())
                .to(pedidosDeadLetterExchange())
                .with(ROUTING_KEY_ERROR);
    }

    @Bean
    public Binding notificacionesDeadLetterBinding() {
        return BindingBuilder.bind(notificacionesDeadLetterQueue())
                .to(pedidosDeadLetterExchange())
                .with(ROUTING_KEY_NOTIFICACION_ERROR);
    }

    @Bean
    public Binding facturacionDeadLetterBinding() {
        return BindingBuilder.bind(facturacionDeadLetterQueue())
                .to(pedidosDeadLetterExchange())
                .with(ROUTING_KEY_FACTURA_ERROR);
    }

    @Bean
    public JacksonJsonMessageConverter jacksonMessageConverter() {
        return new JacksonJsonMessageConverter();
    }
}