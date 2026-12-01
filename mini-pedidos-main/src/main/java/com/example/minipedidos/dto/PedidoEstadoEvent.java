package com.example.minipedidos.dto;

public class PedidoEstadoEvent {

    private Long pedidoId;
    private String estado;
    private String origen;
    private String timestamp;   // ISO-8601, como texto para evitar problemas de serialización

    public PedidoEstadoEvent() {
    }

    public PedidoEstadoEvent(Long pedidoId, String estado, String origen, String timestamp) {
        this.pedidoId = pedidoId;
        this.estado = estado;
        this.origen = origen;
        this.timestamp = timestamp;
    }

    public Long getPedidoId() { return pedidoId; }
    public void setPedidoId(Long pedidoId) { this.pedidoId = pedidoId; }

    public String getEstado() { return estado; }
    public void setEstado(String estado) { this.estado = estado; }

    public String getOrigen() { return origen; }
    public void setOrigen(String origen) { this.origen = origen; }

    public String getTimestamp() { return timestamp; }
    public void setTimestamp(String timestamp) { this.timestamp = timestamp; }

    @Override
    public String toString() {
        return "PedidoEstadoEvent{pedidoId=" + pedidoId + ", estado='" + estado + '\'' +
                ", origen='" + origen + '\'' + ", timestamp='" + timestamp + "'}";
    }
}