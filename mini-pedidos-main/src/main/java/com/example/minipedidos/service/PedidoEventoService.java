package com.example.minipedidos.service;

import com.example.minipedidos.Pedido;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class PedidoEventoService {

    private static final Logger log = LoggerFactory.getLogger(PedidoEventoService.class);

    public void descontarInventario(Pedido pedido) {
        validar(pedido);
        log.info("[INVENTARIO] Descontando {} unidad(es) de '{}' (pedido {})",
                pedido.getCantidad(), pedido.getProducto(), pedido.getId());
    }

    public void notificarCliente(Pedido pedido) {
        validar(pedido);
        log.info("[NOTIFICACIONES] Notificando a '{}' que su pedido {} fue creado",
                pedido.getCliente(), pedido.getId());
    }

    private void validar(Pedido pedido) {
        if (pedido.getCantidad() == null || pedido.getCantidad() <= 0) {
            throw new IllegalArgumentException(
                    "Pedido " + pedido.getId() + " con cantidad inválida: " + pedido.getCantidad());
        }
    }
}