#!/usr/bin/env python3
"""
Script para testar a integração com o Schema Registry.
Registra um esquema Avro e verifica a serialização/desserialização.
"""
import json
import requests
from confluent_kafka import avro
from confluent_kafka.avro import AvroProducer, AvroConsumer
from confluent_kafka.avro.serializer import SerializerError
from kafka_sales_project.config import KafkaConfig

# URL do Schema Registry
SCHEMA_REGISTRY_URL = "http://localhost:8081"

# Esquema Avro para um pedido
ORDER_SCHEMA_STR = """
{
  "namespace": "kafka.sales.avro",
  "type": "record",
  "name": "Order",
  "fields": [
    {"name": "order_id", "type": "int"},
    {"name": "customer_id", "type": "string"},
    {"name": "product_id", "type": "int"},
    {"name": "quantity", "type": "int"},
    {"name": "unit_price", "type": "double"},
    {"name": "total_price", "type": "double"},
    {"name": "status", "type": "string"},
    {"name": "payment_method", "type": "string"},
    {"name": "order_date", "type": "string"}
  ]
}
"""

def register_schema():
    """Registra o esquema no Schema Registry."""
    url = f"{SCHEMA_REGISTRY_URL}/subjects/sales.orders-value/versions"
    headers = {"Content-Type": "application/vnd.schemaregistry.v1+json"}
    data = {"schema": ORDER_SCHEMA_STR}
    
    try:
        response = requests.post(url, headers=headers, json=data)
        response.raise_for_status()
        schema_id = response.json()["id"]
        print(f"✅ Esquema registrado com sucesso! ID: {schema_id}")
        return schema_id
    except requests.exceptions.RequestException as e:
        print(f"❌ Erro ao registrar esquema: {e}")
        if hasattr(e, 'response') and e.response is not None:
            print(f"Resposta do servidor: {e.response.text}")
        return None

def test_avro_serialization():
    """Testa a serialização e desserialização Avro."""
    # Configuração do produtor Avro
    avro_producer = AvroProducer({
        'bootstrap.servers': KafkaConfig.BOOTSTRAP_SERVERS,
        'schema.registry.url': SCHEMA_REGISTRY_URL
    }, default_value_schema=ORDER_SCHEMA_STR)
    
    # Dados de teste
    test_order = {
        'order_id': 9999,
        'customer_id': 'test-customer-123',
        'product_id': 1,
        'quantity': 2,
        'unit_price': 4500.00,
        'total_price': 9000.00,
        'status': 'processing',
        'payment_method': 'credit_card',
        'order_date': '2023-01-01T12:00:00'
    }
    
    try:
        # Enviar mensagem
        avro_producer.produce(
            topic='sales.orders.avro',
            value=test_order,
            key=str(test_order['order_id'])
        )
        avro_producer.flush()
        print("✅ Mensagem serializada e enviada com sucesso!")
        
        # Configurar consumidor Avro
        avro_consumer = AvroConsumer({
            'bootstrap.servers': KafkaConfig.BOOTSTRAP_SERVERS,
            'group.id': 'schema-test-group',
            'auto.offset.reset': 'earliest',
            'schema.registry.url': SCHEMA_REGISTRY_URL
        })
        
        # Inscrever no tópico e consumir a mensagem
        avro_consumer.subscribe(['sales.orders.avro'])
        
        print("Aguardando mensagem...")
        msg = avro_consumer.poll(10.0)
        
        if msg is None:
            print("❌ Nenhuma mensagem recebida")
            return False
            
        if msg.error():
            print(f"❌ Erro ao consumir mensagem: {msg.error()}")
            return False
            
        print("✅ Mensagem desserializada com sucesso:")
        print(json.dumps(msg.value(), indent=2))
        return True
        
    except SerializerError as e:
        print(f"❌ Erro de serialização: {e}")
        return False
    except Exception as e:
        print(f"❌ Erro inesperado: {e}")
        return False
    finally:
        avro_producer.flush()
        if 'avro_consumer' in locals():
            avro_consumer.close()

def main():
    print("=== Teste de Integração com Schema Registry ===\n")
    
    print("1. Registrando esquema no Schema Registry...")
    schema_id = register_schema()
    
    if schema_id is not None:
        print("\n2. Testando serialização/desserialização Avro...")
        test_avro_serialization()
    
    print("\n=== Teste concluído! ===")
    print("\nDica: Verifique o tópico 'sales.orders.avro' no Kafka UI para ver a mensagem.")

if __name__ == "__main__":
    main()
