#!/bin/bash

# Script para instalar os conectores necessários no Kafka Connect

echo "Instalando conector JDBC..."
# Criar diretório para os plugins
mkdir -p /usr/share/confluent-hub-components

# Instalar o conector JDBC
confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:10.7.4

# Instalar o conector MySQL (opcional, mas útil para testes)
confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:10.7.4 --component-dir /usr/share/confluent-hub-components --worker-configs /etc/kafka/connect-distributed.properties

echo "Conectores instalados com sucesso!"
