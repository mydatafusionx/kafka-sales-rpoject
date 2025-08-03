<div align="center">
  <img src="https://img.icons8.com/color/96/000000/apache-kafka.png" alt="Kafka Logo" width="100"/>
  <h1>Projeto Kafka - Sistema de Vendas</h1>
  <p>Processamento de dados de vendas em tempo real com Apache Kafka</p>
  
  [![Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?style=for-the-badge&logo=apache-kafka&logoColor=white)](https://kafka.apache.org/)
  [![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
  [![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)](https://www.docker.com/)
</div>

> Este projeto demonstra o uso do Apache Kafka para processamento de dados de vendas em tempo real, implementando conceitos de arquitetura orientada a eventos (EDA) e processamento de fluxo.

<div align="center">
  <img src="https://img.shields.io/badge/status-em%20desenvolvimento-yellow" alt="Status">
  <img src="https://img.shields.io/github/license/yourusername/kafka-sales-project" alt="License">
  <img src="https://img.shields.io/badge/version-0.1.0-blue" alt="Version">
</div>


## 📊 Diagrama de Arquitetura

```mermaid
flowchart TD
    A[Produtor de Vendas] -->|Envia pedidos| B[Kafka Broker]
    B -->|Armazena| C[Tópico: sales.orders]
    B -->|Armazena| D[Tópico: sales.customers]
    B -->|Armazena| E[Tópico: sales.products]
    F[Consumidor] -->|Lê e processa| C
    G[Kafka Streams] -->|Processa| C
    G -->|Gera| H[Tópico: sales.enriched_orders]
    I[ksqlDB] -->|Consulta| B
    J[Kafka UI] -->|Monitora| B
```

## 🚀 Tecnologias

- **Apache Kafka**: Plataforma de streaming distribuída
- **Kafka Connect**: Framework para conectar Kafka com sistemas externos
- **Kafka Streams**: Biblioteca para processamento de fluxo de dados
- **ksqlDB**: Motor de processamento de fluxo baseado em SQL
- **Schema Registry**: Gerenciamento centralizado de esquemas para dados
- **Python 3.8+**: Linguagem de programação principal
- **Docker e Docker Compose**: Para orquestração de contêineres
- **MySQL**: Banco de dados relacional para integração

## 📦 Estrutura do Projeto

```
.
├── docker-compose.yml      # Configuração dos containers Docker
├── requirements.txt       # Dependências Python
├── kafka_sales_project/   # Código-fonte Python
│   ├── __init__.py
│   ├── config.py          # Configurações do Kafka
│   ├── producer/          # Produtores de mensagens
│   │   └── sales_producer.py
│   ├── consumer/          # Consumidores
│   │   └── sales_consumer.py
│   └── streams/           # Aplicações Kafka Streams
│       └── sales_analytics.py
├── ksqldb/                # Scripts ksqlDB
│   └── sales_analytics.ksql
├── scripts/               # Scripts auxiliares
│   └── connect/
│       ├── setup_mysql.sh
│       └── setup_jdbc_connector.sh
├── connect/               # Plugins do Kafka Connect
└── data/                  # Dados de exemplo
```

## 🛠️ Configuração

1. **Pré-requisitos**
   - Docker e Docker Compose instalados
   - Python 3.8 ou superior
   - Git (opcional, para clonar o repositório)

2. **Iniciando o ambiente**
   ```bash
   # Tornar o script executável
   chmod +x start_environment.sh
   
   # Iniciar o ambiente
   ./start_environment.sh
   ```
   Este script irá:
   - Iniciar todos os serviços (Kafka, Zookeeper, Schema Registry, etc.)
   - Configurar o MySQL com tabelas iniciais
   - Instalar e configurar os conectores JDBC
   - Configurar os tópicos necessários

3. **Instalando dependências Python**
   ```bash
   python -m venv venv
   source venv/bin/activate  # No Windows: venv\Scripts\activate
   pip install -r requirements.txt
   ```

## 🌟 Recursos Implementados

### Produção de Dados
- Geração de dados de vendas simuladas
- Produção assíncrona com confirmação de entrega
- Suporte a múltiplos tópicos (pedidos, clientes, produtos)

### Processamento de Fluxo
- **Kafka Streams**: Processamento de fluxo com estado
- **Agregações em tempo real**: Vendas por produto, método de pagamento, etc.
- **Filtros**: Identificação de pedidos de alto valor
- **Janelas temporais**: Análise de tendências ao longo do tempo

### Integração com Banco de Dados
- **Kafka Connect JDBC**: Sincronização bidirecional com MySQL
- **Esquemas Avro**: Validação de esquema com Schema Registry
- **Tabelas de dimensão**: Produtos e clientes

### Análise com ksqlDB
- Consultas SQL em tempo real
- Agregações contínuas
- Detecção de padrões
- Alertas em tempo real

### Monitoramento
- **Kafka UI**: Interface web para monitoramento
- **Métricas**: Taxa de processamento, latência, etc.
- **Logs**: Depuração e auditoria

## 📊 Tópicos Kafka

### Tópicos Principais
- `sales.orders` - Pedidos de vendas
- `sales.customers` - Dados de clientes
- `sales.products` - Catálogo de produtos
- `sales.enriched_orders` - Pedidos enriquecidos
- `sales.analytics` - Estatísticas de vendas

### Tópicos do Kafka Connect
- `mysql.sales_db.orders` - Sincronização de pedidos do MySQL
- `mysql.sales_db.customers` - Sincronização de clientes do MySQL
- `_schemas` - Esquemas Avro registrados

### Tópicos do ksqlDB
- `PRODUCT_SALES` - Vendas agregadas por produto
- `SALES_BY_PAYMENT_METHOD` - Vendas por método de pagamento
- `HIGH_VALUE_ORDERS` - Pedidos de alto valor
- `LOW_STOCK_ALERTS` - Alertas de estoque baixo

## 🚀 Começando

### Executando o Produtor de Dados
```bash
python run_example.py producer --num-messages 100
```

### Executando o Consumidor
```bash
python run_example.py consumer
```

### Acessando as Ferramentas
- **Kafka UI**: http://localhost:8080
- **Schema Registry**: http://localhost:8081
- **Kafka Connect**: http://localhost:8083
- **ksqlDB Server**: http://localhost:8088

### Executando Consultas ksqlDB
```bash
docker-compose exec ksql-cli ksql http://ksqldb-server:8088
```

## 🛠️ Desenvolvimento

### Estrutura de Dados
- **Pedido**:
  ```json
  {
    "order_id": 1,
    "customer_id": "uuid",
    "product_id": 1,
    "product_name": "Notebook Gamer",
    "quantity": 2,
    "unit_price": 4500.00,
    "total_price": 9000.00,
    "status": "processing",
    "payment_method": "credit_card",
    "order_date": "2023-01-01T12:00:00"
  }
  ```

## 🤝 Contribuição
Contribuições são bem-vindas! Sinta-se à vontade para abrir issues e enviar pull requests.

## 📝 Licença

Este projeto está sob a licença MIT. Veja o arquivo [LICENSE](LICENSE) para mais detalhes.