package com.example.minipedidos.config;

import com.example.minipedidos.Pedido;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

@EnableKafka
@Configuration
public class KafkaConsumerConfig {

    private static final String BOOTSTRAP_SERVERS =
            "localhost:9092,localhost:9093,localhost:9094";

    // ---------- Consumidor ----------

    @Bean
    public ConsumerFactory<String, Pedido> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        JacksonJsonDeserializer<Pedido> valueDeserializer =
                new JacksonJsonDeserializer<>(Pedido.class);
        valueDeserializer.addTrustedPackages("com.example.minipedidos");

        // ErrorHandlingDeserializer evita que un JSON inválido detenga el consumidor
        return new DefaultKafkaConsumerFactory<>(
                props,
                new StringDeserializer(),
                new ErrorHandlingDeserializer<>(valueDeserializer));
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Pedido> kafkaListenerContainerFactory(
            DefaultErrorHandler errorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, Pedido> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.setConcurrency(3);              // 1 hilo por partición
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }

    // ---------- Manejo de errores: reintentos + Dead Letter Topic ----------

    @Bean
    public DefaultErrorHandler errorHandler() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        // Plantilla para mensajes válidos (objeto -> JSON)
        KafkaTemplate<String, Object> jsonTemplate = new KafkaTemplate<>(
                new DefaultKafkaProducerFactory<>(props,
                        new StringSerializer(), new JacksonJsonSerializer<Object>()));

        // Plantilla para mensajes que no se pudieron deserializar (bytes originales)
        KafkaTemplate<String, byte[]> bytesTemplate = new KafkaTemplate<>(
                new DefaultKafkaProducerFactory<>(props,
                        new StringSerializer(), new ByteArraySerializer()));

        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, bytesTemplate);
        templates.put(Object.class, jsonTemplate);

        // Envía el mensaje fallido a <topico>.DLT, en la misma partición
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(templates);

        // 2 reintentos, 1 segundo entre cada uno; luego va al DLT
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 2L));

        // Datos inválidos no se arreglan reintentando: van directo al DLT
        handler.addNotRetryableExceptions(IllegalArgumentException.class);
        return handler;
    }

    // Dead Letter Topic: mismas particiones que el tópico original
// Dead Letter Topic: Spring Kafka 4 usa el sufijo "-dlt"
@Bean
public NewTopic pedidosCreadosDlt() {
    return new NewTopic("pedidos.creados.event-dlt", 3, (short) 3);
}
}