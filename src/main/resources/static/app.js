/* ==========================================================================
   RIACHUELO // KAFKA MISSION CONTROL v2 - APP.JS
   Apple & Tesla Dark Theme (#050507) Glassmorphism
   Carregar Estoque, Extrato Contábil PostgreSQL, 6 Atalhos, 4 Nós e Logs
   ========================================================================== */

document.addEventListener('DOMContentLoaded', () => {
    const orderForm = document.getElementById('order-form');
    const eventLog = document.getElementById('event-log');
    const jsonViewer = document.getElementById('json-viewer');
    const payloadStatus = document.getElementById('payload-status');
    const eventCounter = document.getElementById('event-counter');
    const btnClearLogs = document.getElementById('btn-clear-logs');
    const estoqueGrid = document.getElementById('estoque-grid');
    const tabelaTransacoesBody = document.getElementById('tabela-transacoes-body');

    let eventCount = 0;

    // Carregar Saldo de Estoque e Extrato Contábil ao Abrir a Página
    carregarEstoque();
    carregarTransacoes();

    // Atualização automática a cada 2 segundos
    setInterval(() => {
        carregarTransacoes();
    }, 2000);

    async function carregarEstoque() {
        try {
            const response = await fetch('/api/pedidos/estoque');
            if (response.ok) {
                const estoqueMap = await response.json();
                renderEstoque(estoqueMap);
            } else {
                estoqueGrid.innerHTML = `<div class="estoque-loading" style="color: var(--neon-red);">Erro ao carregar saldo (HTTP ${response.status})</div>`;
            }
        } catch (error) {
            estoqueGrid.innerHTML = `<div class="estoque-loading" style="color: var(--neon-red);">Falha de conexão: ${error.message}</div>`;
        }
    }

    function renderEstoque(estoqueMap) {
        if (!estoqueMap || Object.keys(estoqueMap).length === 0) {
            estoqueGrid.innerHTML = `<div class="estoque-loading">Nenhum produto cadastrado no estoque.</div>`;
            return;
        }

        estoqueGrid.innerHTML = '';
        for (const [produto, qtd] of Object.entries(estoqueMap)) {
            const card = document.createElement('div');
            card.className = 'estoque-card';
            card.innerHTML = `
                <span class="estoque-name">${escapeHtml(produto)}</span>
                <span class="estoque-qty">${qtd} un</span>
                <span class="estoque-status">Disponível</span>
            `;
            estoqueGrid.appendChild(card);
        }
    }

    async function carregarTransacoes() {
        if (!tabelaTransacoesBody) return;

        try {
            const response = await fetch('/api/pedidos/transacoes');
            if (!response.ok) {
                tabelaTransacoesBody.innerHTML = `
                    <tr>
                        <td colspan="9" style="padding: 14px; text-align: center; color: #ef4444;">
                            Erro ao consultar extrato PostgreSQL (HTTP ${response.status})
                        </td>
                    </tr>`;
                return;
            }

            const transacoes = await response.json();
            renderTransacoes(transacoes);
        } catch (error) {
            tabelaTransacoesBody.innerHTML = `
                <tr>
                    <td colspan="9" style="padding: 14px; text-align: center; color: #ef4444;">
                        Falha de conexão com PostgreSQL: ${escapeHtml(error.message)}
                    </td>
                </tr>`;
        }
    }

    function renderTransacoes(transacoes) {
        if (!Array.isArray(transacoes) || transacoes.length === 0) {
            tabelaTransacoesBody.innerHTML = `
                <tr>
                    <td colspan="9" style="padding: 14px; text-align: center; color: #8a99ad;">
                        Nenhuma transação contábil registrada ainda. Dispare um pedido acima!
                    </td>
                </tr>`;
            return;
        }

        tabelaTransacoesBody.innerHTML = transacoes.map(tx => {
            const id = tx.id ?? '-';
            const dataHoraRaw = tx.criado_em ?? tx.data_hora ?? tx.dataHora ?? tx.created_at ?? '-';
            const dataHora = formatarDataHora(dataHoraRaw);
            const operacao = tx.tipo_operacao ?? tx.operacao ?? 'VENDA';
            const produto = tx.produto_sku ?? tx.produto ?? '-';
            const qtd = tx.quantidade ?? tx.qtd ?? 1;
            const pagamento = tx.metodo_pagamento ?? tx.pagamento ?? '-';
            const parcelas = tx.parcelas ?? 1;
            const valorRaw = tx.valor_final ?? tx.valorFinal ?? tx.valor_total ?? tx.valor ?? 0;
            const valorFormatado = Number(valorRaw).toLocaleString('pt-BR', { style: 'currency', currency: 'BRL' });
            const status = String(tx.status ?? 'PROCESSADO').toUpperCase();

            return `
                <tr style="border-bottom: 1px solid rgba(255,255,255,0.06);">
                    <td style="padding: 10px; font-family: 'JetBrains Mono', monospace; color: #00f0ff;">#${escapeHtml(id)}</td>
                    <td style="padding: 10px; color: #8a99ad; font-size: 0.8rem;">${escapeHtml(dataHora)}</td>
                    <td style="padding: 10px; font-weight: 600;">${escapeHtml(operacao)}</td>
                    <td style="padding: 10px;">${escapeHtml(produto)}</td>
                    <td style="padding: 10px; font-family: 'JetBrains Mono', monospace;">${escapeHtml(qtd)}</td>
                    <td style="padding: 10px;">${escapeHtml(pagamento)}</td>
                    <td style="padding: 10px; font-family: 'JetBrains Mono', monospace;">${escapeHtml(parcelas)}x</td>
                    <td style="padding: 10px; font-family: 'JetBrains Mono', monospace; font-weight: 700; color: #ffffff;">${escapeHtml(valorFormatado)}</td>
                    <td style="padding: 10px;">${renderStatusBadge(status)}</td>
                </tr>
            `;
        }).join('');
    }

    function renderStatusBadge(status) {
        let bg = 'rgba(245, 158, 11, 0.15)';
        let color = '#f59e0b';
        let border = 'rgba(245, 158, 11, 0.4)';

        if (status.includes('APROVAD') || status.includes('CONCLUID') || status.includes('REPOST') || status.includes('COMPENSAD') || status.includes('PAGO') || status.includes('SUCESSO')) {
            bg = 'rgba(16, 185, 129, 0.15)';
            color = '#10b981';
            border = 'rgba(16, 185, 129, 0.4)';
        } else if (status.includes('BLOQUEAD') || status.includes('ERRO') || status.includes('DLT') || status.includes('NEGAD') || status.includes('FALHA') || status.includes('SEM_ESTOQUE')) {
            bg = 'rgba(239, 68, 68, 0.15)';
            color = '#ef4444';
            border = 'rgba(239, 68, 68, 0.4)';
        }

        return `<span style="display: inline-block; padding: 3px 8px; border-radius: 6px; font-size: 0.72rem; font-weight: 700; letter-spacing: 0.5px; background: ${bg}; color: ${color}; border: 1px solid ${border};">${escapeHtml(status)}</span>`;
    }

    function formatarDataHora(valor) {
        if (!valor || valor === '-') return '-';
        // Se já vier formatado pelo TO_CHAR do PostgreSQL (ex: "08/12 21:15:30"), retorna direto
        if (typeof valor === 'string' && valor.includes('/')) return valor;
        const dt = new Date(valor);
        if (isNaN(dt.getTime())) return String(valor);
        return dt.toLocaleString('pt-BR', {
            day: '2-digit',
            month: '2-digit',
            year: 'numeric',
            hour: '2-digit',
            minute: '2-digit',
            second: '2-digit'
        });
    }

    // 6 Atalhos de Cenários Rápidos
    const quickScenarios = {
        'pix': {
            tipoOperacao: 'VENDA',
            clienteId: 'CLI-100',
            produto: 'Smartphone 5G Pro 256GB',
            quantidade: 1,
            valor: 2899.90,
            metodoPagamento: 'PIX',
            parcelas: 1
        },
        'credito-juros': {
            tipoOperacao: 'VENDA',
            clienteId: 'CLI-101',
            produto: 'Notebook-Gamer',
            quantidade: 1,
            valor: 6499.00,
            metodoPagamento: 'CARTAO_CREDITO',
            parcelas: 10
        },
        'carne-6x': {
            tipoOperacao: 'VENDA',
            clienteId: 'CLI-102',
            produto: 'Jaqueta-Jeans',
            quantidade: 2,
            valor: 199.90,
            metodoPagamento: 'CARNE',
            parcelas: 6
        },
        'boleto-d3': {
            tipoOperacao: 'VENDA',
            clienteId: 'CLI-103',
            produto: 'Tenis-Corrida',
            quantidade: 1,
            valor: 399.00,
            metodoPagamento: 'BOLETO',
            parcelas: 1
        },
        'cartao-bloqueado': {
            tipoOperacao: 'VENDA',
            clienteId: 'CLI-FRAUD-99',
            produto: 'Smartphone 5G Pro 256GB',
            quantidade: 2,
            valor: 2899.90,
            metodoPagamento: 'CARTAO_BLOQUEADO',
            parcelas: 1
        },
        'reposicao-b2b': {
            tipoOperacao: 'COMPRA_FORNECEDOR',
            clienteId: 'B2B-SUPPLIER-01',
            produto: 'Smartphone 5G Pro 256GB',
            quantidade: 20,
            valor: 2200.00,
            metodoPagamento: 'PIX_B2B',
            parcelas: 1
        }
    };

    document.querySelectorAll('.btn-quick').forEach(btn => {
        btn.addEventListener('click', () => {
            const action = btn.getAttribute('data-action');
            const data = quickScenarios[action];
            if (data) {
                document.getElementById('tipoOperacao').value = data.tipoOperacao;
                document.getElementById('clienteId').value = data.clienteId;
                document.getElementById('produto').value = data.produto;
                document.getElementById('quantidade').value = data.quantidade;
                document.getElementById('valor').value = data.valor;
                document.getElementById('metodoPagamento').value = data.metodoPagamento;
                document.getElementById('parcelas').value = data.parcelas;

                addLog(`Atalho "${btn.textContent.trim()}" aplicado ao formulário.`, 'sys', 'SYSTEM');
            }
        });
    });

    // Limpar Logs
    btnClearLogs.addEventListener('click', () => {
        eventLog.innerHTML = '';
        addLog('Event logs limpos pelo operador.', 'sys', 'SYSTEM');
    });

    // Submissão do Formulário (POST /api/pedidos)
    orderForm.addEventListener('submit', async (e) => {
        e.preventDefault();

        const payload = {
            tipoOperacao: document.getElementById('tipoOperacao').value,
            clienteId: document.getElementById('clienteId').value,
            produto: document.getElementById('produto').value,
            quantidade: parseInt(document.getElementById('quantidade').value),
            valor: parseFloat(document.getElementById('valor').value),
            metodoPagamento: document.getElementById('metodoPagamento').value,
            parcelas: parseInt(document.getElementById('parcelas').value)
        };

        // Atualizar inspetor JSON e logs imediatamente
        updateJsonViewer(payload, 'ENVIANDO...', 'idle');
        addLog(`Disparando ${payload.tipoOperacao} para [${payload.clienteId}] | ${payload.produto} (Qtd: ${payload.quantidade}) [${payload.metodoPagamento}]`, 'sys', 'PRODUCER');

        // Animar Nó 1 (API Gateway)
        animateNode('node-api', 'active');

        try {
            const response = await fetch('/api/pedidos', {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json'
                },
                body: JSON.stringify(payload)
            });

            if (response.ok) {
                const responseText = await response.text();
                eventCount++;
                eventCounter.textContent = `${eventCount} EVENTOS`;

                addLog(`Sucesso no envio ao Kafka: ${responseText}`, 'success', 'KAFKA');
                updateJsonViewer({
                    ...payload,
                    statusKafka: "PUBLICADO",
                    respostaServidor: responseText,
                    timestamp: new Date().toISOString()
                }, 'PUBLICADO', 'success');

                // Animar sequência dos 4 nós (Estoque -> Financeiro -> Expedição ou DLT)
                setTimeout(() => animateNode('node-estoque', 'active'), 300);
                setTimeout(() => animateNode('node-financeiro', 'active'), 600);

                if (payload.metodoPagamento === 'CARTAO_BLOQUEADO') {
                    setTimeout(() => {
                        animateNode('node-dlt', 'error');
                        addLog(`⚠️ Alerta de Fraude: Pagamento bloqueado! Roteado para a Dead Letter Topic (DLT).`, 'error', 'DLT');
                    }, 900);
                } else {
                    setTimeout(() => {
                        animateNode('node-expedicao', 'active');
                        addLog(`🚀 Pedido processado com sucesso pelos consumidores Kafka (Estoque, Financeiro, Expedição).`, 'success', 'FULFILLMENT');
                    }, 900);
                }

                // Recarregar estoque e extrato PostgreSQL 1.2s após o POST
                setTimeout(() => {
                    carregarEstoque();
                    carregarTransacoes();
                    addLog(`Saldo de estoque e extrato contábil atualizados.`, 'sys', 'POSTGRES');
                }, 1200);

                // Segunda atualização aos 3.8s para capturar Boleto D+3 e retentativas DLT
                setTimeout(() => {
                    carregarEstoque();
                    carregarTransacoes();
                }, 3800);

            } else {
                const errText = await response.text();
                addLog(`Erro HTTP ${response.status}: ${errText}`, 'error', 'API_ERROR');
                updateJsonViewer({ erro: errText, status: response.status }, 'ERRO', 'error');
                animateNode('node-api', 'error');
            }

        } catch (error) {
            addLog(`Falha de conexão: ${error.message}`, 'error', 'NETWORK');
            updateJsonViewer({ exception: error.message }, 'FALHA', 'error');
            animateNode('node-api', 'error');
        }
    });

    function updateJsonViewer(obj, statusText, statusClass) {
        jsonViewer.textContent = JSON.stringify(obj, null, 2);
        payloadStatus.textContent = statusText;
        payloadStatus.className = `status-pill ${statusClass}`;
    }

    function addLog(message, type = 'system', badgeText = 'SYSTEM') {
        const timeStr = new Date().toISOString().split('T')[1].slice(0, 12);
        const entry = document.createElement('div');
        entry.className = `log-entry ${type}`;
        
        entry.innerHTML = `
            <span class="log-time">[${timeStr}]</span>
            <span class="log-badge ${getBadgeClass(type)}">${badgeText}</span>
            <span class="log-msg">${escapeHtml(message)}</span>
        `;
        
        eventLog.appendChild(entry);
        eventLog.scrollTop = eventLog.scrollHeight;
    }

    function getBadgeClass(type) {
        switch(type) {
            case 'success': return 'ok';
            case 'error': return 'err';
            case 'warn': return 'wrn';
            default: return 'sys';
        }
    }

    function animateNode(nodeId, stateClass) {
        const node = document.getElementById(nodeId);
        if (node) {
            node.classList.add(stateClass);
            setTimeout(() => {
                node.classList.remove(stateClass);
            }, 2500);
        }
    }

    function escapeHtml(text) {
        const map = {
            '&': '&amp;',
            '<': '&lt;',
            '>': '&gt;',
            '"': '&quot;',
            "'": '&#039;'
        };
        return String(text).replace(/[&<>"']/g, function(m) { return map[m]; });
    }

    // Log inicial de boas-vindas
    setTimeout(() => {
        addLog('Mission Control v2 inicializado. Glassmorphism #050507 ativo.', 'success', 'READY');
    }, 400);
});