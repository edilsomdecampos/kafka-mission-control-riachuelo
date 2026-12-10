CREATE TABLE IF NOT EXISTS produtos_estoque (
    sku TEXT PRIMARY KEY,
    nome TEXT NOT NULL,
    saldo_disponivel INTEGER NOT NULL CHECK (saldo_disponivel >= 0),
    custo_unitario NUMERIC(10,2) NOT NULL,
    preco_venda NUMERIC(10,2) NOT NULL,
    atualizado_em TIMESTAMPTZ DEFAULT NOW()
);

INSERT INTO produtos_estoque (sku, nome, saldo_disponivel, custo_unitario, preco_venda) 
VALUES 
    ('Jaqueta-Jeans', 'Jaqueta Jeans', 50, 80.00, 199.99),
    ('Smartphone 5G Pro 256GB', 'Smartphone 5G Pro 256GB', 20, 1500.00, 2999.99),
    ('Notebook-Gamer', 'Notebook Gamer', 15, 3500.00, 6499.99),
    ('Tenis-Corrida', 'Tênis Corrida', 40, 120.00, 299.99)
ON CONFLICT (sku) DO NOTHING;

CREATE TABLE IF NOT EXISTS transacoes_varejo (
    id BIGSERIAL PRIMARY KEY,
    tipo_operacao TEXT NOT NULL,
    cliente_id TEXT NOT NULL,
    produto_sku TEXT NOT NULL,
    quantidade INTEGER NOT NULL,
    valor_base NUMERIC(10,2) NOT NULL,
    valor_final NUMERIC(10,2) NOT NULL,
    parcelas INTEGER NOT NULL DEFAULT 1,
    valor_parcela NUMERIC(10,2) NOT NULL,
    metodo_pagamento TEXT NOT NULL,
    status TEXT NOT NULL,
    etapa_logistica TEXT,
    criado_em TIMESTAMPTZ DEFAULT NOW()
);
