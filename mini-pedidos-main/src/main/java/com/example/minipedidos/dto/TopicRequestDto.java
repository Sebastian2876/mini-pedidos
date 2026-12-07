package com.example.minipedidos.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;

import java.util.HashMap;
import java.util.Map;

public class TopicRequestDto {

    @NotBlank(message = "El nombre del tópico no puede estar vacío")
    @Pattern(regexp = "^[a-zA-Z0-9._-]+$", message = "El nombre del tópico contiene caracteres no válidos")
    private String name;

    @Min(value = 1, message = "Debe tener al menos 1 partición")
    private int partitions = 3;

    @Min(value = 1, message = "El factor de replicación debe ser al menos 1")
    private short replicationFactor = 3;

    // Ej: {"retention.ms": "604800000", "cleanup.policy": "delete"}
    private Map<String, String> configs = new HashMap<>();

    public TopicRequestDto() {}

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    public int getPartitions() { return partitions; }
    public void setPartitions(int partitions) { this.partitions = partitions; }

    public short getReplicationFactor() { return replicationFactor; }
    public void setReplicationFactor(short replicationFactor) { this.replicationFactor = replicationFactor; }

    public Map<String, String> getConfigs() { return configs; }
    public void setConfigs(Map<String, String> configs) { this.configs = configs; }
}
