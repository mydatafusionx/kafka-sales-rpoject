#!/bin/bash

# Iniciar os containers
echo "Iniciando os containers Docker..."
docker-compose up -d

# Aguardar os serviços estarem prontos
echo -n "Aguardando os serviços estarem prontos"
until curl -s http://localhost:8083/ > /dev/null; do
    echo -n "."
    sleep 5
done
echo ""

# Instalar os conectores
echo "Instalando conectores..."
docker-compose exec -T kafka-connect /bin/bash -c "confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:10.7.4"

# Reiniciar o Kafka Connect para carregar os conectores
echo "Reiniciando o Kafka Connect..."
docker-compose restart kafka-connect

# Aguardar o Kafka Connect reiniciar
echo -n "Aguardando o Kafka Connect reiniciar"
until curl -s http://localhost:8083/ > /dev/null; do
    echo -n "."
    sleep 5
done
echo ""

# Configurar o MySQL
echo "Configurando o MySQL..."
docker cp scripts/connect/setup_mysql.sh mysql:/tmp/setup_mysql.sh
docker-compose exec -T mysql /bin/bash -c "chmod +x /tmp/setup_mysql.sh && /tmp/setup_mysql.sh"

# Configurar os conectores JDBC
echo "Configurando os conectores JDBC..."
docker cp scripts/connect/setup_jdbc_connector.sh kafka-connect:/tmp/setup_jdbc_connector.sh
docker-compose exec -T kafka-connect /bin/bash -c "chmod +x /tmp/setup_jdbc_connector.sh && /tmp/setup_jdbc_connector.sh"

echo "Ambiente configurado com sucesso!"
echo "Acesse o Kafka UI em: http://localhost:8080"
echo "Acesse o Schema Registry em: http://localhost:8081"
echo "Acesse o Kafka Connect em: http://localhost:8083"
