package br.com.riachuelo.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Collections;
import java.util.Map;

@RestController
@RequestMapping("/api/pedidos")
public class PedidoController {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final EstoqueService estoqueService;
    private final JdbcTemplate jdbcTemplate;

    public PedidoController(KafkaTemplate<String, String> kafkaTemplate,
                            ObjectMapper objectMapper,
                            EstoqueService estoqueService,
                            JdbcTemplate jdbcTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.estoqueService = estoqueService;
        this.jdbcTemplate = jdbcTemplate;
    }

    @GetMapping("/estoque")
    public ResponseEntity listarEstoque() {
        return ResponseEntity.ok(estoqueService.listarTodos());
    }

    @GetMapping("/transacoes")
    public ResponseEntity<?> listarTransacoes() {
        try {
            return ResponseEntity.ok(
                jdbcTemplate.queryForList("SELECT * FROM transacoes_varejo ORDER BY id DESC LIMIT 15")
            );
        } catch (Exception e) {
            return ResponseEntity.ok(Collections.emptyList());
        }
    }

    @PostMapping
    public ResponseEntity<String> criarPedido(@RequestBody Map<String, Object> pedido) {
        try {
            pedido.putIfAbsent("tipoOperacao", "VENDA");
            pedido.putIfAbsent("quantidade", 1);
            pedido.putIfAbsent("parcelas", 1);

            String tipoOperacao = String.valueOf(pedido.get("tipoOperacao"));
            String clienteId = String.valueOf(pedido.getOrDefault("clienteId", "default-client"));
            String jsonPayload = objectMapper.writeValueAsString(pedido);

            String topico = "COMPRA_FORNECEDOR".equalsIgnoreCase(tipoOperacao) ? "compras-estoque" : "pedidos-criados";
            kafkaTemplate.send(topico, clienteId, jsonPayload);

            return ResponseEntity.ok("Mensagem enviada com sucesso para o tópico " + topico + "!");
        } catch (Exception e) {
            return ResponseEntity.internalServerError().body("Erro ao serializar pedido: " + e.getMessage());
        }
    }
}