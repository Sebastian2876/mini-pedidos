package com.example.minipedidos;
import java.util.List;
import java.util.Map;
import org.springframework.web.bind.annotation.*;
@RestController
public class PedidoController {
  private final PedidoProducer p1;
  private final PedidoSqsProducer p2;
  public PedidoController(PedidoProducer p1, PedidoSqsProducer p2) { this.p1 = p1; this.p2 = p2; }
  @GetMapping("/pedidos")
  public Object listar() { return List.of(Map.of("id", "PED-1001", "producto", "Laptop", "cantidad", 1, "estado", "INVENTARIO_DESCONTADO")); }
  @PostMapping("/pedidos")
  public String crear(@RequestBody Pedido pedido) { p1.enviarPedido(pedido); p2.enviarPedido(pedido); return "Pedido enviado"; }
}
