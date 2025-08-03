#!/usr/bin/env python3
"""
Script para testar a integração entre ksqlDB e MySQL.
Executa consultas no ksqlDB e verifica se os dados estão sendo processados corretamente.
"""
import requests
import json
import time
from kafka_sales_project.config import KafkaConfig

# Configurações do ksqlDB
KSQLDB_SERVER = "http://localhost:8088"

def execute_ksql_query(query):
    """Executa uma consulta no ksqlDB e retorna os resultados."""
    try:
        headers = {
            'Content-Type': 'application/vnd.ksql.v1+json',
            'Accept': 'application/vnd.ksql.v1+json'
        }
        
        # Para consultas de streaming, usamos o endpoint de consulta
        if 'SELECT' in query.upper() and 'CREATE' not in query.upper():
            data = {
                'ksql': query,
                'streamsProperties': {
                    'ksql.streams.auto.offset.reset': 'earliest'
                }
            }
            response = requests.post(
                f"{KSQLDB_SERVER}/query",
                headers=headers,
                data=json.dumps(data)
            )
        else:
            # Para comandos DDL
            data = {'ksql': query}
            response = requests.post(
                f"{KSQLDB_SERVER}/ksql",
                headers=headers,
                data=json.dumps(data)
            )
        
        response.raise_for_status()
        return response.json()
    except Exception as e:
        print(f"❌ Erro ao executar consulta ksqlDB: {e}")
        if 'response' in locals():
            print(f"Resposta do servidor: {response.text}")
        return None

def test_ksql_queries():
    """Executa uma série de testes no ksqlDB."""
    print("\n🧪 Testando consultas ksqlDB...")
    
    # 1. Verificar se o stream de pedidos existe
    print("\n1. Verificando stream de pedidos...")
    result = execute_ksql_query("SHOW STREAMS;")
    if result and any('ORDERS_STREAM' in str(stream) for stream in result):
        print("✅ Stream ORDERS_STREAM encontrada!")
    else:
        print("❌ Stream ORDERS_STREAM não encontrada.")
        return False
    
    # 2. Executar uma consulta de contagem de pedidos
    print("\n2. Contando pedidos...")
    result = execute_ksql_query(
        "SELECT COUNT(*) AS ORDER_COUNT FROM ORDERS_STREAM GROUP BY 1 EMIT CHANGES;"
    )
    
    if result and len(result) > 1:  # A primeira linha é o cabeçalho
        print(f"✅ Consulta de contagem retornou {len(result)-1} resultados")
        print(f"   Primeiros resultados: {json.dumps(result[1:3], indent=2)}")
    else:
        print("❌ Nenhum resultado retornado na consulta de contagem.")
    
    # 3. Verificar a tabela de vendas por produto
    print("\n3. Verificando vendas por produto...")
    result = execute_ksql_query("SHOW TABLES;")
    if result and any('PRODUCT_SALES' in str(table) for table in result):
        print("✅ Tabela PRODUCT_SALES encontrada!")
        
        # Pegar alguns dados da tabela
        sales_data = execute_ksql_query(
            "SELECT * FROM PRODUCT_SALES LIMIT 3;"
        )
        if sales_data and len(sales_data) > 1:
            print("   Dados de vendas por produto:")
            for row in sales_data[1:]:  # Pular o cabeçalho
                print(f"   - {json.dumps(row['row']['columns'], indent=4)}")
    else:
        print("❌ Tabela PRODUCT_SALES não encontrada.")
    
    # 4. Testar uma consulta de agregação
    print("\n4. Testando agregação de vendas por método de pagamento...")
    result = execute_ksql_query("""
        SELECT 
            PAYMENT_METHOD, 
            COUNT(*) AS ORDER_COUNT,
            SUM(TOTAL_PRICE) AS TOTAL_REVENUE
        FROM ORDERS_STREAM
        WINDOW TUMBLING (SIZE 1 HOUR)
        GROUP BY PAYMENT_METHOD
        EMIT CHANGES;
    """)
    
    if result and len(result) > 1:
        print("✅ Consulta de agregação retornou resultados")
        print(f"   Primeiros resultados: {json.dumps(result[1:3], indent=2)}")
    else:
        print("❌ Nenhum resultado retornado na consulta de agregação.")
    
    return True

def main():
    print("=== Teste de Integração ksqlDB ===\n")
    
    # Aguardar o ksqlDB iniciar
    print("Aguardando o ksqlDB iniciar...")
    time.sleep(10)  # Aguardar 10 segundos para o ksqlDB iniciar
    
    # Executar testes
    test_ksql_queries()
    
    print("\n=== Teste concluído! ===")
    print("\nDica: Use o ksqlDB CLI para explorar mais consultas:")
    print("  docker-compose exec ksql-cli ksql http://ksqldb-server:8088")

if __name__ == "__main__":
    main()
