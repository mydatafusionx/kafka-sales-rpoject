#!/usr/bin/env python3
"""
Script para executar exemplos do projeto Kafka Sales.
"""
import argparse
import sys
import time
import subprocess
from pathlib import Path
from kafka_sales_project.producer.sales_producer import SalesProducer
from kafka_sales_project.consumer.sales_consumer import SalesConsumer
from kafka_sales_project.streams.sales_analytics import SalesStreamsProcessor
from kafka_sales_project.config import KafkaConfig

# Caminho base do projeto
BASE_DIR = Path(__file__).parent.absolute()

def run_producer(num_messages: int):
    """Executa o produtor de vendas."""
    print(f"Iniciando produtor para gerar {num_messages} mensagens...")
    producer = SalesProducer()
    
    try:
        for i in range(num_messages):
            producer.produce_order()
            print(f"Mensagem {i+1}/{num_messages} enviada")
            time.sleep(1)  # Pequena pausa entre as mensagens
    except KeyboardInterrupt:
        print("\nInterrupção do usuário. Encerrando...")
    finally:
        producer.close()

def run_consumer():
    """Executa o consumidor de vendas."""
    print("Iniciando consumidor...")
    consumer = SalesConsumer()
    
    try:
        consumer.consume_orders()
    except KeyboardInterrupt:
        print("\nInterrupção do usuário. Encerrando...")
    finally:
        consumer.close()

def run_streams():
    """Executa o processador de streams."""
    print("Iniciando processador de streams...")
    processor = SalesStreamsProcessor()
    
    try:
        processor.start()
        print("Processador de streams em execução. Pressione Ctrl+C para encerrar.")
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nInterrupção do usuário. Encerrando...")
    finally:
        processor.close()

def run_mysql_test():
    """Executa o teste de integração com MySQL."""
    print("Executando teste de integração MySQL-Kafka...")
    script_path = BASE_DIR / "scripts" / "test_mysql_kafka_integration.py"
    subprocess.run(["python3", str(script_path)], check=True)

def run_ksqldb_test():
    """Executa o teste de integração com ksqlDB."""
    print("Executando teste de integração ksqlDB...")
    script_path = BASE_DIR / "scripts" / "test_ksqldb_integration.py"
    subprocess.run(["python3", str(script_path)], check=True)

def run_ksql_cli():
    """Inicia o cliente interativo ksqlDB."""
    print("Iniciando ksqlDB CLI...")
    print("\nDica: Tente executar 'SHOW STREAMS;' ou 'SHOW TABLES;' para começar.")
    print("Pressione Ctrl+D para sair.\n")
    subprocess.run([
        "docker", "compose", "exec", "-it", "ksql-cli", 
        "ksql", "http://ksqldb-server:8088"
    ], check=True)

def main():
    """Função principal."""
    parser = argparse.ArgumentParser(description='Executar exemplos do Kafka Sales')
    subparsers = parser.add_subparsers(dest='command', help='Comando para executar')
    
    # Parser para o comando producer
    producer_parser = subparsers.add_parser('producer', help='Executar o produtor')
    producer_parser.add_argument(
        '--num-messages', 
        type=int, 
        default=10,
        help='Número de mensagens a serem enviadas (padrão: 10)'
    )
    
    # Parser para o comando consumer
    subparsers.add_parser('consumer', help='Executar o consumidor')
    
    # Parser para o comando streams
    subparsers.add_parser('streams', help='Executar o processador de streams')
    
    # Parser para o comando de teste MySQL
    subparsers.add_parser('test-mysql', help='Testar integração com MySQL')
    
    # Parser para o comando de teste ksqlDB
    subparsers.add_parser('test-ksqldb', help='Testar integração com ksqlDB')
    
    # Parser para o comando ksql-cli
    subparsers.add_parser('ksql', help='Abrir o cliente interativo ksqlDB')
    
    args = parser.parse_args()
    
    if not args.command:
        parser.print_help()
        sys.exit(1)
    
    if args.command == 'producer':
        run_producer(args.num_messages)
    elif args.command == 'consumer':
        run_consumer()
    elif args.command == 'streams':
        run_streams()
    elif args.command == 'test-mysql':
        run_mysql_test()
    elif args.command == 'test-ksqldb':
        run_ksqldb_test()
    elif args.command == 'ksql':
        run_ksql_cli()

if __name__ == "__main__":
    main()
