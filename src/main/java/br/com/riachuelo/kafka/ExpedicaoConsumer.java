package br.com.riachuelo.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class ExpedicaoConsumer {

    private final ObjectMapper objectMapper;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public ExpedicaoConsumer(ObjectMapper objectMapper, KafkaTemplate<String, String> kafkaTemplate) {
        this.objectMapper = objectMapper;
        this.kafkaTemplate = kafkaTemplate;
    }

    @KafkaListener(topics = "pagamentos-aprovados", groupId = "expedicao-riachuelo")
    public void consumir(ConsumerRecord<String, String> record) {
        try {
            @SuppressWarnings("unchecked")
            Map<String, Object> payload = objectMapper.readValue(record.value(), Map.class);
            
            String status = (String) payload.get("status");

            boolean aprovado = status != null && 
                (status.toUpperCase().startsWith("APROVADO") || "BOLETO_COMPENSADO_D3".equalsIgnoreCase(status));

            if (aprovado) {
                payload.put("etapa", "ETIQUETA_GERADA");
                String novoJson = objectMapper.writeValueAsString(payload);
                kafkaTemplate.send("expedicao-transportadora", record.key(), novoJson);
                System.out.println("[EXPEDICAO] Etiqueta gerada: " + novoJson);
            } else {
                payload.put("etapa", "AGUARDANDO_AUDITORIA");
                String novoJson = objectMapper.writeValueAsString(payload);
                kafkaTemplate.send("mesa-antifraude", record.key(), novoJson);
                System.out.println("[EXPEDICAO] Mesa antifraude: " + novoJson);
            }
        } catch (JsonProcessingException e) {
            System.err.println("[EXPEDICAO] Erro ao processar JSON: " + e.getMessage());
        }
    }
}
