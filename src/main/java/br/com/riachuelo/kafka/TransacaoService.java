package br.com.riachuelo.kafka;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import java.util.Map;

@Service
public class TransacaoService {

    private final JdbcTemplate jdbcTemplate;

    public TransacaoService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public void registrar(String tipoOperacao, String clienteId, String produtoSku, int quantidade,
                          double valorBase, double valorFinal, int parcelas, double valorParcela,
                          String metodoPagamento, String status, String etapaLogistica) {

        BigDecimal vb = BigDecimal.valueOf(valorBase).setScale(2, RoundingMode.HALF_UP);
        BigDecimal vf = BigDecimal.valueOf(valorFinal).setScale(2, RoundingMode.HALF_UP);
        BigDecimal vp = BigDecimal.valueOf(valorParcela).setScale(2, RoundingMode.HALF_UP);

        String sql = "INSERT INTO transacoes_varejo (tipo_operacao, cliente_id, produto_sku, quantidade, " +
                     "valor_base, valor_final, parcelas, valor_parcela, metodo_pagamento, status, etapa_logistica) " +
                     "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

        jdbcTemplate.update(sql,
                tipoOperacao,
                clienteId,
                produtoSku,
                quantidade,
                vb,
                vf,
                parcelas,
                vp,
                metodoPagamento,
                status,
                etapaLogistica
        );
    }

    public List<Map<String, Object>> listarUltimas() {
        String sql = "SELECT id, tipo_operacao, cliente_id, produto_sku, quantidade, valor_base, valor_final, " +
                     "parcelas, valor_parcela, metodo_pagamento, status, etapa_logistica, " +
                     "TO_CHAR(criado_em, 'DD/MM HH24:MI:SS') AS criado_em " +
                     "FROM transacoes_varejo ORDER BY id DESC LIMIT 20";
        return jdbcTemplate.queryForList(sql);
    }
}
