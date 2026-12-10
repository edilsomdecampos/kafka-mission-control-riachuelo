package br.com.riachuelo.kafka.model;

import java.math.BigDecimal;

public class PedidoEvento {
    private String pedidoId;
    private String clienteId;
    private String produto;
    private BigDecimal valor;
    private String metodoPagamento;
    private String status;

    public PedidoEvento() {}

    public PedidoEvento(String pedidoId, String clienteId, String produto, BigDecimal valor, String metodoPagamento, String status) {
        this.pedidoId = pedidoId;
        this.clienteId = clienteId;
        this.produto = produto;
        this.valor = valor;
        this.metodoPagamento = metodoPagamento;
        this.status = status;
    }

    public String getPedidoId() {
        return pedidoId;
    }

    public void setPedidoId(String pedidoId) {
        this.pedidoId = pedidoId;
    }

    public String getClienteId() {
        return clienteId;
    }

    public void setClienteId(String clienteId) {
        this.clienteId = clienteId;
    }

    public String getProduto() {
        return produto;
    }

    public void setProduto(String produto) {
        this.produto = produto;
    }

    public BigDecimal getValor() {
        return valor;
    }

    public void setValor(BigDecimal valor) {
        this.valor = valor;
    }

    public String getMetodoPagamento() {
        return metodoPagamento;
    }

    public void setMetodoPagamento(String metodoPagamento) {
        this.metodoPagamento = metodoPagamento;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    @Override
    public String toString() {
        return "PedidoEvento{" +
                "pedidoId='" + pedidoId + '\'' +
                ", clienteId='" + clienteId + '\'' +
                ", produto='" + produto + '\'' +
                ", valor=" + valor +
                ", metodoPagamento='" + metodoPagamento + '\'' +
                ", status='" + status + '\'' +
                '}';
    }
}
