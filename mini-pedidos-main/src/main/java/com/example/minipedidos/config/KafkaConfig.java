package com.example.minipedidos.config;

import com.example.minipedidos.Pedido;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConfig {

    private static final String BOOTSTRAP_SERVERS =
            "localhost:9092,localhost:9093,localhost:9094";

    // Crea los tópicos en el clúster al arrancar la app
    @Bean
    public KafkaAdmin kafkaAdmin() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        return new KafkaAdmin(configs);
    }

    @Bean
    public ProducerFactory<String, Pedido> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        return new DefaultKafkaProducerFactory<>(
                props,
                new StringSerializer(),
                new JacksonJsonSerializer<Pedido>());
    }

    @Bean
    public KafkaTemplate<String, Pedido> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    @Bean
    public NewTopic pedidosCreadosTopic() {
        Map<String, String> configs = new HashMap<>();
        configs.put("retention.ms", "604800000");   // 7 días
        configs.put("cleanup.policy", "delete");

        return new NewTopic("pedidos.creados.event", 3, (short) 3)
                .configs(configs);
    }

    @Bean
    public NewTopic pedidosEstadoTopic() {
        Map<String, String> configs = new HashMap<>();
        configs.put("cleanup.policy", "compact");   // conserva el último estado por clave

        return new NewTopic("pedidos.estado.event", 3, (short) 3)
                .configs(configs);
    }
}