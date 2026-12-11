🚀 Kafka Mission Control — Event-Driven Order Choreography

Painel de observabilidade e coreografia de microsserviços orientados a eventos (Event-Driven Architecture) construído com Java 21, Spring Boot, Apache Kafka e PostgreSQL. O sistema simula e monitora em tempo real o fluxo distribuído de processamento de pedidos de varejo de alta escala, garantindo resiliência, rastreabilidade e tolerância a falhas.

🏗️ Arquitetura e Fluxo de Eventos

O sistema opera sob o padrão de Coreografia de Eventos, eliminando o acoplamento síncrono entre os domínios de negócio:

[Mission Control UI] 
       │ (POST /api/orders)
       ▼
[Order Producer API] ──▶ Topic: pedidos.criados
                              │
         ┌────────────────────┼────────────────────┐
         ▼                    ▼                    ▼
 [Estoque Service]   [Financeiro Service]   [Expedição Service]
         │                    │                    │
         └────────────────────┼────────────────────┘
                              ▼
                  Topic: pedidos.status / DLT
                              │
                              ▼
               [PostgreSQL Audit & Telemetry]


Pilares Técnicos Implementados

Disparo Assíncrono & Alta Vazão: Publicação desacoplada de eventos de pedidos em tópicos particionados no Apache Kafka.

Coreografia Distribuída: Processamento paralelo e independente entre os contextos de Estoque, Financeiro e Expedição.

Resiliência & Dead Letter Topic (DLT): Tratamento automatizado de falhas transitórias com políticas de Retry não-bloqueante e isolamento de mensagens corrompidas em filas DLT (pedidos.dlt) para reprocessamento seguro.

Auditoria & Telemetria em Tempo Real: Persistência de estado e histórico de transição de cada evento no PostgreSQL, alimentando o painel de monitoramento ao vivo.

🛠️ Stack Tecnológica

Linguagem: Java 21 (LTS)

Framework: Spring Boot 3.3.4 (Spring Web, Spring for Apache Kafka, Spring Data JPA)

Mensageria: Apache Kafka

Banco de Dados: PostgreSQL

Front-end (Mission Control): HTML5, CSS3, JavaScript (Vanilla) com atualização em tempo real

⚙️ Como Executar Localmente

Pré-requisitos

Java 21 instalado

Apache Kafka em execução na porta 9092

PostgreSQL ativo na porta 5432

Passo a passo

Clone o repositório:

git clone https://github.com/edilsomdecampos/kafka-mission-control-riachuelo.git
cd kafka-mission-control-riachuelo


Configure o banco de dados:
Ajuste as credenciais do PostgreSQL e o endereço do broker Kafka no arquivo src/main/resources/application.properties:

server.port=8089
spring.kafka.bootstrap-servers=localhost:9092
spring.datasource.url=jdbc:postgresql://localhost:5432/seu_banco
spring.datasource.username=postgres
spring.datasource.password=sua_senha


Inicie a aplicação:
Execute a classe principal PedidosKafkaApplication.java pela sua IDE (Eclipse / IntelliJ) ou via Maven:

./mvnw spring-boot:run


Acesse o Mission Control:
Abra o navegador em http://localhost:8089 para disparar pedidos e acompanhar a coreografia de eventos em tempo real.

👨‍💻 Autor

Edilsom de Campos

Engenheiro de Software | Arquitetura Distribuída, Java, Spring Boot & Apache Kafka
