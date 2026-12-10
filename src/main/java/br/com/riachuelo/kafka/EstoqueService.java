package br.com.riachuelo.kafka;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.LinkedHashMap;
import java.util.Map;

@Service
public class EstoqueService {

    private final JdbcTemplate jdbcTemplate;

    public EstoqueService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public int consultarSaldo(String produto) {
        String sql = "SELECT COALESCE(saldo_disponivel, 0) FROM produtos_estoque WHERE sku = ?";
        Integer saldo = jdbcTemplate.queryForObject(sql, Integer.class, produto);
        return saldo != null ? saldo : 0;
    }

    public boolean reservarOuBaixar(String produto, int qtd) {
        String sql = "UPDATE produtos_estoque SET saldo_disponivel = saldo_disponivel - ?, atualizado_em = NOW() WHERE sku = ? AND saldo_disponivel >= ?";
        int linhasAfetadas = jdbcTemplate.update(sql, qtd, produto, qtd);
        return linhasAfetadas > 0;
    }

    public int reporEstoque(String produto, int qtd) {
        String sql = "UPDATE produtos_estoque SET saldo_disponivel = saldo_disponivel + ?, atualizado_em = NOW() WHERE sku = ? RETURNING saldo_disponivel";
        Integer saldo = jdbcTemplate.queryForObject(sql, Integer.class, qtd, produto);
        return saldo != null ? saldo : 0;
    }

    public Map<String, Integer> listarTodos() {
        String sql = "SELECT sku, saldo_disponivel FROM produtos_estoque ORDER BY sku";
        Map<String, Integer> resultado = new LinkedHashMap<>();
        jdbcTemplate.query(sql, rs -> {
            resultado.put(rs.getString("sku"), rs.getInt("saldo_disponivel"));
        });
        return resultado;
    }
}
