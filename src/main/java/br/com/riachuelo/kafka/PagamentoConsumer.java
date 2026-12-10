package br.com.riachuelo.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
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
public class PagamentoConsumer {

    private final ObjectMapper objectMapper;
    private final KafkaTemplate kafkaTemplate;
    private final TransacaoService transacaoService;

    public PagamentoConsumer(ObjectMapper objectMapper,
                             KafkaTemplate kafkaTemplate,
                             TransacaoService transacaoService) {
        this.objectMapper = objectMapper;
        this.kafkaTemplate = kafkaTemplate;
        this.transacaoService = transacaoService;
    }

    @RetryableTopic(attempts = "2", backoff = @Backoff(delay = 1000))
    @KafkaListener(topics = "pagamentos-pendentes", groupId = "financeiro-riachuelo")
    public void processarPagamento(ConsumerRecord record) {
        try {
            Map pedidoMap = objectMapper.readValue(String.valueOf(record.value()), Map.class);

            String tipoOperacao = String.valueOf(pedidoMap.getOrDefault("tipoOperacao", "VENDA"));
            String clienteId = String.valueOf(pedidoMap.getOrDefault("clienteId", "CLI-DEFAULT"));
            String produto = String.valueOf(pedidoMap.getOrDefault("produto", "Produto"));
            int quantidade = Integer.parseInt(String.valueOf(pedidoMap.getOrDefault("quantidade", "1")));
            String metodoPagamento = String.valueOf(pedidoMap.getOrDefault("metodoPagamento", ""));
            double valorUnitario = Double.parseDouble(String.valueOf(pedidoMap.getOrDefault("valor", "0")));
            int parcelas = Integer.parseInt(String.valueOf(pedidoMap.getOrDefault("parcelas", "1")));

            double valorBase = valorUnitario * quantidade;
            double valorFinal = valorBase;
            double valorParcela = valorBase;
            String status = "APROVADO";

            if ("CARTAO_BLOQUEADO".equalsIgnoreCase(metodoPagamento)) {
                throw new RuntimeException("Cartao bloqueado - enviado para DLT");
            } else if ("PIX".equalsIgnoreCase(metodoPagamento) || "CARTAO_DEBITO".equalsIgnoreCase(metodoPagamento)) {
                parcelas = 1;
                valorFinal = valorBase;
                valorParcela = valorBase;
                status = "APROVADO_A_VISTA";
            } else if ("CARTAO_CREDITO".equalsIgnoreCase(metodoPagamento)) {
                if (parcelas <= 6) {
                    valorFinal = valorBase;
                } else {
                    double taxa = 0.0199;
                    valorFinal = valorBase * Math.pow(1 + taxa, parcelas);
                }
                valorParcela = parcelas > 0 ? valorFinal / parcelas : valorFinal;
                status = valorFinal > 5000.0 ? "EM_ANALISE_RISCO" : "APROVADO";
            } else if ("CARNE".equalsIgnoreCase(metodoPagamento)) {
                double taxa = 0.0249;
                valorFinal = valorBase * Math.pow(1 + taxa, parcelas);
                valorParcela = parcelas > 0 ? valorFinal / parcelas : valorFinal;
                status = valorFinal > 3000.0 ? "EM_ANALISE_RISCO" : "APROVADO_CARNE";
            } else {
                status = valorBase > 5000.0 ? "EM_ANALISE_RISCO" : "APROVADO";
            }

            double vfRound = Math.round(valorFinal * 100.0) / 100.0;
            double vpRound = Math.round(valorParcela * 100.0) / 100.0;

            pedidoMap.put("parcelas", parcelas);
            pedidoMap.put("valorFinal", vfRound);
            pedidoMap.put("valorParcela", vpRound);
            pedidoMap.put("status", status);

            String payloadSaida = objectMapper.writeValueAsString(pedidoMap);
            kafkaTemplate.send("pagamentos-aprovados", String.valueOf(record.key()), payloadSaida);

            transacaoService.registrar(
                    tipoOperacao, clienteId, produto, quantidade,
                    valorBase, vfRound, parcelas, vpRound,
                    metodoPagamento, status, "EXPEDICAO_LIBERADA"
            );

            System.out.printf("[FINANCEIRO] Partição: %d | Offset: %d | Status: %s | ValorFinal: %.2f | ValorParcela: %.2f%n",
                    record.partition(), record.offset(), status, vfRound, vpRound);

        } catch (RuntimeException e) {
            throw e;
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Erro ao serializar/desserializar JSON no PagamentoConsumer", e);
        }
    }

    @KafkaListener(topics = "boletos-compensacao-d3", groupId = "financeiro-boleto-d3")
    public void processarBoletoD3(ConsumerRecord record) {
        try {
            Thread.sleep(3000);

            Map pedidoMap = objectMapper.readValue(String.valueOf(record.value()), Map.class);

            String tipoOperacao = String.valueOf(pedidoMap.getOrDefault("tipoOperacao", "VENDA"));
            String clienteId = String.valueOf(pedidoMap.getOrDefault("clienteId", "CLI-DEFAULT"));
            String produto = String.valueOf(pedidoMap.getOrDefault("produto", "Produto"));
            int quantidade = Integer.parseInt(String.valueOf(pedidoMap.getOrDefault("quantidade", "1")));
            double valorUnitario = Double.parseDouble(String.valueOf(pedidoMap.getOrDefault("valor", "0")));
            double valorBase = valorUnitario * quantidade;

            pedidoMap.put("status", "BOLETO_COMPENSADO_D3");

            String payloadSaida = objectMapper.writeValueAsString(pedidoMap);
            kafkaTemplate.send("pagamentos-aprovados", String.valueOf(record.key()), payloadSaida);

            transacaoService.registrar(
                    tipoOperacao, clienteId, produto, quantidade,
                    valorBase, valorBase, 1, valorBase,
                    "BOLETO", "BOLETO_COMPENSADO_D3", "EXPEDICAO_LIBERADA"
            );

            System.out.printf("[FINANCEIRO BOLETO D3] Partição: %d | Offset: %d | Status: BOLETO_COMPENSADO_D3%n",
                    record.partition(), record.offset());

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Thread interrompida no processarBoletoD3", e);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Erro ao serializar/desserializar JSON no processarBoletoD3", e);
        }
    }

    @DltHandler
    public void ouvirDltPagamento(ConsumerRecord record) {
        try {
            Map pedidoMap = objectMapper.readValue(String.valueOf(record.value()), Map.class);
            String tipoOperacao = String.valueOf(pedidoMap.getOrDefault("tipoOperacao", "VENDA"));
            String clienteId = String.valueOf(pedidoMap.getOrDefault("clienteId", "CLI-DEFAULT"));
            String produto = String.valueOf(pedidoMap.getOrDefault("produto", "Produto"));
            int quantidade = Integer.parseInt(String.valueOf(pedidoMap.getOrDefault("quantidade", "1")));
            double valorUnitario = Double.parseDouble(String.valueOf(pedidoMap.getOrDefault("valor", "0")));
            double valorBase = valorUnitario * quantidade;

            transacaoService.registrar(
                    tipoOperacao, clienteId, produto, quantidade,
                    valorBase, valorBase, 1, valorBase,
                    "CARTAO_BLOQUEADO", "BLOQUEADO_DLT", "RETIDO_FRAUDE"
            );
        } catch (Exception ignored) {
        }

        System.out.printf("ALERTA DLT FINANCEIRO - Tópico: %s | Partição: %d | Offset: %d | Payload: %s%n",
                record.topic(), record.partition(), record.offset(), record.value());
    }
}