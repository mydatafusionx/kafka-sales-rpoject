#!/bin/bash

# Script para configurar o conector JDBC no Kafka Connect

# URL da API REST do Kafka Connect
CONNECT_URL="http://localhost:8083/connectors"

# Função para verificar se um conector existe
connector_exists() {
    curl -s -o /dev/null -w "%{http_code}" "$CONNECT_URL/$1" | grep -q 200
}

# Configuração do conector para a tabela de pedidos
if ! connector_exists "jdbc-source-orders"; then
    echo "Criando conector JDBC para a tabela de pedidos..."
    curl -X POST -H "Content-Type: application/json" --data '{
        "name": "jdbc-source-orders",
        "config": {
            "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
            "connection.url": "jdbc:mysql://mysql:3306/sales_db?user=kafka&password=kafkapassword",
            "mode": "incrementing",
            "incrementing.column.name": "id",
            "table.whitelist": "orders",
            "topic.prefix": "mysql.",
            "poll.interval.ms": "5000",
            "validate.non.null": false,
            "key.converter": "org.apache.kafka.connect.json.JsonConverter",
            "key.converter.schemas.enable": false,
            "value.converter": "io.confluent.connect.avro.AvroConverter",
            "value.converter.schema.registry.url": "http://schema-registry:8081"
        }
    }' $CONNECT_URL
fi

# Configuração do conector para a tabela de clientes
if ! connector_exists "jdbc-source-customers"; then
    echo "Criando conector JDBC para a tabela de clientes..."
    curl -X POST -H "Content-Type: application/json" --data '{
        "name": "jdbc-source-customers",
        "config": {
            "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
            "connection.url": "jdbc:mysql://mysql:3306/sales_db?user=kafka&password=kafkapassword",
            "mode": "timestamp+incrementing",
            "incrementing.column.name": "id",
            "timestamp.column.name": "created_at",
            "table.whitelist": "customers",
            "topic.prefix": "mysql.",
            "poll.interval.ms": "10000",
            "validate.non.null": false,
            "key.converter": "org.apache.kafka.connect.json.JsonConverter",
            "key.converter.schemas.enable": false,
            "value.converter": "io.confluent.connect.avro.AvroConverter",
            "value.converter.schema.registry.url": "http://schema-registry:8081"
        }
    }' $CONNECT_URL
fi

echo "Configuração dos conectores JDBC concluída!"
