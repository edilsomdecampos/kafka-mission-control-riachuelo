package br.com.riachuelo.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
@SuppressWarnings({"rawtypes", "unchecked"})
public class PedidoConsumer {

    private final ObjectMapper objectMapper;
    private final KafkaTemplate kafkaTemplate;
    private final EstoqueService estoqueService;
    private final TransacaoService transacaoService;

    public PedidoConsumer(ObjectMapper objectMapper,
                          KafkaTemplate kafkaTemplate,
                          EstoqueService estoqueService,
                          TransacaoService transacaoService) {
        this.objectMapper = objectMapper;
        this.kafkaTemplate = kafkaTemplate;
        this.estoqueService = estoqueService;
        this.transacaoService = transacaoService;
    }

    @RetryableTopic(attempts = "3", backoff = @Backoff(delay = 1000))
    @KafkaListener(topics = "pedidos-criados", groupId = "estoque-riachuelo")
    public void consumirPedido(ConsumerRecord record) {
        try {
            Map pedidoMap = objectMapper.readValue(String.valueOf(record.value()), Map.class);

            String produto = String.valueOf(pedidoMap.getOrDefault("produto", "Produto-Desconhecido"));

            int qtd = 1;
            Object qtdObj = pedidoMap.get("quantidade");
            if (qtdObj != null) {
                try {
                    qtd = Integer.parseInt(qtdObj.toString());
                } catch (NumberFormatException e) {
                    qtd = 1;
                }
            }

            boolean reservou = estoqueService.reservarOuBaixar(produto, qtd);
            if (!reservou) {
                throw new RuntimeException("Estoque insuficiente para: " + produto);
            }

            String metodoPagamento = String.valueOf(pedidoMap.getOrDefault("metodoPagamento", "PIX"));

            if ("BOLETO".equalsIgnoreCase(metodoPagamento)) {
                pedidoMap.put("status", "BOLETO_AGUARDANDO_COMPENSACAO_D3");
                pedidoMap.put("prazoCompensacao", "3 dias uteis");
                String jsonAtualizado = objectMapper.writeValueAsString(pedidoMap);
                kafkaTemplate.send("boletos-compensacao-d3", String.valueOf(record.key()), jsonAtualizado);
            } else {
                pedidoMap.put("status", "AGUARDANDO_PAGAMENTO");
                String jsonAtualizado = objectMapper.writeValueAsString(pedidoMap);
                kafkaTemplate.send("pagamentos-pendentes", String.valueOf(record.key()), jsonAtualizado);
            }

            System.out.printf("Partição: %d | Offset: %d | Mensagem processada: %s%n",
                    record.partition(), record.offset(), pedidoMap);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            System.out.printf("Partição: %d | Offset: %d | Erro ao processar mensagem (raw): %s | Causa: %s%n",
                    record.partition(), record.offset(), record.value(), e.getMessage());
            throw new RuntimeException("Erro ao processar pedido", e);
        }
    }

    @KafkaListener(topics = "compras-estoque", groupId = "estoque-compras-riachuelo")
    public void consumirCompraEstoque(ConsumerRecord record) {
        try {
            Map compraMap = objectMapper.readValue(String.valueOf(record.value()), Map.class);

            String clienteId = String.valueOf(compraMap.getOrDefault("clienteId", "FORNECEDOR-B2B"));
            String produto = String.valueOf(compraMap.getOrDefault("produto", "Produto-Desconhecido"));

            int qtd = 1;
            Object qtdObj = compraMap.get("quantidade");
            if (qtdObj != null) {
                try {
                    qtd = Integer.parseInt(qtdObj.toString());
                } catch (NumberFormatException e) {
                    qtd = 1;
                }
            }

            double valorUnitario = Double.parseDouble(String.valueOf(compraMap.getOrDefault("valor", "0")));
            double valorBase = valorUnitario * qtd;

            estoqueService.reporEstoque(produto, qtd);

            String metodoPagamento = String.valueOf(compraMap.getOrDefault("metodoPagamento", "PIX_B2B"));
            double valorFinal = valorBase;
            int parcelas = 1;

            if ("PIX_B2B".equalsIgnoreCase(metodoPagamento)) {
                compraMap.put("desconto", "5%");
                valorFinal = Math.round(valorBase * 0.95 * 100.0) / 100.0;
            } else if ("BOLETO_30_60_90".equalsIgnoreCase(metodoPagamento)) {
                compraMap.put("parcelas", "3 parcelas 30/60/90");
                parcelas = 3;
            }

            double valorParcela = Math.round((valorFinal / parcelas) * 100.0) / 100.0;

            compraMap.put("status", "ESTOQUE_REPOSTO");
            String jsonAtualizado = objectMapper.writeValueAsString(compraMap);
            kafkaTemplate.send("contas-a-pagar", String.valueOf(record.key()), jsonAtualizado);

            transacaoService.registrar(
                    "COMPRA_FORNECEDOR", clienteId, produto, qtd,
                    valorBase, valorFinal, parcelas, valorParcela,
                    metodoPagamento, "ESTOQUE_REPOSTO", "RECEBIMENTO_CD"
            );

            System.out.printf("Compra Estoque - Partição: %d | Offset: %d | Reposto: %s (Qtd: %d)%n",
                    record.partition(), record.offset(), produto, qtd);

        } catch (Exception e) {
            System.out.printf("Erro ao processar compra-estoque: %s | Causa: %s%n",
                    record.value(), e.getMessage());
        }
    }

    @DltHandler
    public void ouvirDlt(ConsumerRecord record) {
        try {
            Map pedidoMap = objectMapper.readValue(String.valueOf(record.value()), Map.class);
            String clienteId = String.valueOf(pedidoMap.getOrDefault("clienteId", "CLI-DEFAULT"));
            String produto = String.valueOf(pedidoMap.getOrDefault("produto", "Produto-Desconhecido"));
            int qtd = Integer.parseInt(String.valueOf(pedidoMap.getOrDefault("quantidade", "1")));
            double valorUnitario = Double.parseDouble(String.valueOf(pedidoMap.getOrDefault("valor", "0")));
            String metodoPagamento = String.valueOf(pedidoMap.getOrDefault("metodoPagamento", "PIX"));
            double valorBase = valorUnitario * qtd;

            transacaoService.registrar(
                    "VENDA", clienteId, produto, qtd,
                    valorBase, valorBase, 1, valorBase,
                    metodoPagamento, "SEM_ESTOQUE_DLT", "CANCELADO_RUPTURA"
            );
        } catch (Exception ignored) {
        }

        System.out.printf("ALERTA DLT - Mensagem enviada para a Tópico DLT! Tópico: %s | Partição: %d | Offset: %d | Payload: %s%n",
                record.topic(), record.partition(), record.offset(), record.value());
    }
}