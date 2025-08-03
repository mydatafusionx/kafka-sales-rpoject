#!/usr/bin/env python3
"""
Script para testar a integração entre MySQL e Kafka.
Insere dados de teste no MySQL e verifica se são sincronizados com o Kafka.
"""
import mysql.connector
import json
import time
from kafka import KafkaConsumer
from kafka_sales_project.config import KafkaConfig

# Configurações do MySQL
MYSQL_CONFIG = {
    'host': 'localhost',
    'port': 3306,
    'user': 'kafka',
    'password': 'kafkapassword',
    'database': 'sales_db'
}

def insert_test_data():
    """Insere dados de teste no MySQL."""
    try:
        conn = mysql.connector.connect(**MYSQL_CONFIG)
        cursor = conn.cursor(dictionary=True)
        
        # Inserir cliente de teste
        cursor.execute("""
            INSERT IGNORE INTO customers (id, name, email, phone, registration_date)
            VALUES (%s, %s, %s, %s, %s)
        """, (
            'test-customer-123',
            'Cliente de Teste',
            'teste@exemplo.com',
            '11999999999',
            '2023-01-01 10:00:00'
        ))
        
        # Inserir pedido de teste
        cursor.execute("""
            INSERT INTO orders (id, customer_id, product_id, quantity, 
                              unit_price, total_price, status, 
                              payment_method, order_date)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            999999,  # ID alto para não conflitar com dados reais
            'test-customer-123',
            1,  # ID do produto Notebook Gamer
            2,  # Quantidade
            4500.00,  # Preço unitário
            9000.00,  # Preço total
            'processing',
            'credit_card',
            '2023-01-01 12:00:00'
        ))
        
        conn.commit()
        print("✅ Dados de teste inseridos no MySQL com sucesso!")
        
    except Exception as e:
        print(f"❌ Erro ao inserir dados de teste: {e}")
    finally:
        if 'conn' in locals() and conn.is_connected():
            cursor.close()
            conn.close()

def verify_kafka_message():
    """Verifica se a mensagem foi enviada para o Kafka."""
    try:
        # Configurar o consumidor para o tópico de pedidos do MySQL
        consumer = KafkaConsumer(
            'mysql.sales_db.orders',
            bootstrap_servers=KafkaConfig.BOOTSTRAP_SERVERS,
            auto_offset_reset='earliest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            consumer_timeout_ms=10000  # Timeout de 10 segundos
        )
        
        print("\n🔍 Procurando mensagem no tópico 'mysql.sales_db.orders'...")
        
        # Procurar a mensagem de teste
        for message in consumer:
            msg_value = message.value
            if isinstance(msg_value, dict) and msg_value.get('id') == 999999:
                print("\n✅ Mensagem encontrada no Kafka!")
                print("Conteúdo da mensagem:")
                print(json.dumps(msg_value, indent=2, ensure_ascii=False))
                return True
        
        print("❌ Mensagem de teste não encontrada no Kafka após 10 segundos.")
        return False
        
    except Exception as e:
        print(f"❌ Erro ao verificar mensagem no Kafka: {e}")
        return False
    finally:
        if 'consumer' in locals():
            consumer.close()

def main():
    print("=== Teste de Integração MySQL-Kafka ===\n")
    
    # Inserir dados de teste no MySQL
    print("1. Inserindo dados de teste no MySQL...")
    insert_test_data()
    
    # Aguardar um pouco para o Kafka Connect processar
    print("\n2. Aguardando processamento pelo Kafka Connect...")
    time.sleep(10)  # Aguardar 10 segundos para processamento
    
    # Verificar se a mensagem chegou no Kafka
    print("\n3. Verificando mensagem no Kafka...")
    verify_kafka_message()
    
    print("\n=== Teste concluído! ===")

if __name__ == "__main__":
    main()
