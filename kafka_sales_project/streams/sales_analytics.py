import json
import time
from datetime import datetime
from confluent_kafka import Consumer, Producer, KafkaError, KafkaException
from confluent_kafka.avro import AvroConsumer, AvroProducer
from confluent_kafka.avro.serializer import SerializerError
from confluent_kafka.avro.load import load, loads
from confluent_kafka.avro import CachedSchemaRegistryClient
from ..config import KafkaConfig

class SalesStreamsProcessor:
    """
    Processador de streams para análise de vendas em tempo real.
    Gera estatísticas agregadas sobre os pedidos de vendas.
    """
    
    def __init__(self):
        self.running = True
        self.schema_registry = CachedSchemaRegistryClient({'url': 'http://localhost:8081'})
        
        # Configuração do consumidor
        consumer_config = {
            'bootstrap.servers': KafkaConfig.BOOTSTRAP_SERVERS,
            'group.id': 'sales-analytics-group',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False
        }
        
        # Configuração do produtor
        producer_config = {
            'bootstrap.servers': KafkaConfig.BOOTSTRAP_SERVERS,
            'client.id': 'sales-analytics-producer'
        }
        
        self.consumer = Consumer(consumer_config)
        self.producer = Producer(producer_config)
        
        # Dicionário para armazenar estatísticas em memória
        self.stats = {
            'total_orders': 0,
            'total_revenue': 0.0,
            'products_sold': {},
            'status_distribution': {},
            'revenue_by_hour': {},
            'last_updated': datetime.now().isoformat()
        }
    
    def delivery_report(self, err, msg):
        """Chamado quando uma mensagem é entregue ou falha"""
        if err is not None:
            print(f'Falha ao enviar mensagem: {err}')
    
    def process_order(self, order):
        """Processa um pedido e atualiza as estatísticas"""
        try:
            # Atualiza contagem total de pedidos
            self.stats['total_orders'] += 1
            
            # Atualiza receita total
            total_price = float(order.get('total_price', 0))
            self.stats['total_revenue'] += total_price
            
            # Atualiza contagem por produto
            product_name = order.get('product_name', 'unknown')
            self.stats['products_sold'][product_name] = self.stats['products_sold'].get(product_name, 0) + 1
            
            # Atualiza distribuição de status
            status = order.get('status', 'unknown')
            self.stats['status_distribution'][status] = self.stats['status_distribution'].get(status, 0) + 1
            
            # Agrupa receita por hora
            order_time = datetime.fromisoformat(order.get('order_date', datetime.now().isoformat()))
            hour_key = order_time.strftime('%Y-%m-%d %H:00')
            self.stats['revenue_by_hour'][hour_key] = self.stats['revenue_by_hour'].get(hour_key, 0) + total_price
            
            # Atualiza timestamp da última atualização
            self.stats['last_updated'] = datetime.now().isoformat()
            
            return True
        except Exception as e:
            print(f"Erro ao processar pedido: {e}")
            return False
    
    def produce_analytics(self):
        """Envia as estatísticas para o tópico de análises"""
        try:
            self.producer.produce(
                'sales.analytics',
                key='latest_stats',
                value=json.dumps(self.stats),
                callback=self.delivery_report
            )
            self.producer.flush()
            print("Estatísticas enviadas com sucesso!")
        except Exception as e:
            print(f"Erro ao enviar estatísticas: {e}")
    
    def consume_orders(self):
        """Consome mensagens do tópico de pedidos e processa as estatísticas"""
        try:
            self.consumer.subscribe([KafkaConfig.TOPIC_ORDERS])
            print("Iniciando processamento de estatísticas de vendas...")
            
            last_update = time.time()
            update_interval = 5  # segundos
            
            while self.running:
                msg = self.consumer.poll(timeout=1.0)
                
                if msg is None:
                    continue
                    
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        print(f"Fim da partição alcançado {msg.topic()} [{msg.partition()}] @ {msg.offset()}")
                    else:
                        raise KafkaException(msg.error())
                else:
                    try:
                        order = json.loads(msg.value())
                        self.process_order(order)
                        
                        # Envia estatísticas a cada intervalo definido
                        current_time = time.time()
                        if current_time - last_update >= update_interval:
                            self.produce_analytics()
                            self.print_stats()
                            last_update = current_time
                        
                        # Confirma o processamento da mensagem
                        self.consumer.commit(asynchronous=False)
                        
                    except json.JSONDecodeError as e:
                        print(f"Erro ao decodificar mensagem: {e}")
                    except Exception as e:
                        print(f"Erro ao processar mensagem: {e}")
                        
        except KeyboardInterrupt:
            print("\nInterrupção do teclado detectada...")
        except Exception as e:
            print(f"Erro no consumidor: {e}")
        finally:
            self.consumer.close()
            print("Consumidor finalizado.")
    
    def print_stats(self):
        """Exibe as estatísticas atuais no console"""
        print("\n" + "="*50)
        print("ESTATÍSTICAS DE VENDAS EM TEMPO REAL")
        print("="*50)
        print(f"Total de pedidos: {self.stats['total_orders']}")
        print(f"Receita total: R$ {self.stats['total_revenue']:.2f}")
        
        print("\nProdutos mais vendidos:")
        for product, count in sorted(self.stats['products_sold'].items(), key=lambda x: x[1], reverse=True)[:5]:
            print(f"  - {product}: {count} unidades")
            
        print("\nDistribuição de status:")
        for status, count in self.stats['status_distribution'].items():
            print(f"  - {status}: {count} pedidos")
            
        print("\nReceita por hora:")
        for hour, revenue in sorted(self.stats['revenue_by_hour'].items())[-5:]:
            print(f"  - {hour}: R$ {revenue:.2f}")
            
        print(f"\nÚltima atualização: {self.stats['last_updated']}")
        print("="*50 + "\n")

def run_sales_analytics():
    """Função para iniciar o processamento de estatísticas de vendas"""
    processor = SalesStreamsProcessor()
    try:
        processor.consume_orders()
    except KeyboardInterrupt:
        print("\nEncerrando processamento de estatísticas...")
    except Exception as e:
        print(f"Erro inesperado: {e}")
    finally:
        processor.consumer.close()

if __name__ == "__main__":
    run_sales_analytics()
