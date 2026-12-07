package com.example.minipedidos.service;

import com.example.minipedidos.dto.QueueRequestDto;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Locale;

@Service
public class RabbitAdminService {

    private final AmqpAdmin amqpAdmin;

    public RabbitAdminService(AmqpAdmin amqpAdmin) {
        this.amqpAdmin = amqpAdmin;
    }

    public void createQueue(QueueRequestDto dto) {
        if (dto == null || dto.getName() == null || dto.getName().isBlank()) {
            throw new IllegalArgumentException("El nombre de la cola no puede estar vacio");
        }
        Queue queue = new Queue(dto.getName().trim(), dto.isDurable(), false, dto.isAutoDelete());
        amqpAdmin.declareQueue(queue);
    }

    public boolean deleteQueue(String queueName) {
        if (queueName == null || queueName.isBlank()) {
            throw new IllegalArgumentException("El nombre de la cola no puede estar vacio");
        }
        return amqpAdmin.deleteQueue(queueName.trim());
    }

    public void createExchange(String name, String type, boolean durable) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("El nombre del exchange no puede estar vacio");
        }
        if (type == null || type.isBlank()) {
            throw new IllegalArgumentException("El tipo de exchange es obligatorio");
        }

        String cleanName = name.trim();
        switch (type.trim().toLowerCase(Locale.ROOT)) {
            case "direct" -> amqpAdmin.declareExchange(new DirectExchange(cleanName, durable, false));
            case "topic" -> amqpAdmin.declareExchange(new TopicExchange(cleanName, durable, false));
            case "fanout" -> amqpAdmin.declareExchange(new FanoutExchange(cleanName, durable, false));
            default -> throw new IllegalArgumentException("Tipo de exchange no soportado: " + type);
        }
    }

    public boolean deleteExchange(String exchangeName) {
        if (exchangeName == null || exchangeName.isBlank()) {
            throw new IllegalArgumentException("El nombre del exchange no puede estar vacio");
        }
        return amqpAdmin.deleteExchange(exchangeName.trim());
    }

    public void createBinding(String queueName, String exchangeName, String routingKey) {
        if (queueName == null || queueName.isBlank()
                || exchangeName == null || exchangeName.isBlank()
                || routingKey == null || routingKey.isBlank()) {
            throw new IllegalArgumentException("queueName, exchangeName y routingKey son obligatorios");
        }

        Binding binding = new Binding(
                queueName.trim(),
                Binding.DestinationType.QUEUE,
                exchangeName.trim(),
                routingKey.trim(),
                new HashMap<>()
        );
        amqpAdmin.declareBinding(binding);
    }

    public void removeBinding(String queueName, String exchangeName, String routingKey) {
        if (queueName == null || queueName.isBlank()
                || exchangeName == null || exchangeName.isBlank()
                || routingKey == null || routingKey.isBlank()) {
            throw new IllegalArgumentException("queueName, exchangeName y routingKey son obligatorios");
        }

        Binding binding = new Binding(
                queueName.trim(),
                Binding.DestinationType.QUEUE,
                exchangeName.trim(),
                routingKey.trim(),
                new HashMap<>()
        );
        amqpAdmin.removeBinding(binding);
    }
}