import json
from confluent_kafka import Consumer, KafkaError, KafkaException
from ..config import KafkaConfig

class SalesConsumer:
    def __init__(self):
        self.consumer = Consumer(KafkaConfig.CONSUMER_CONFIG)
        self.running = True
        
    def consume_orders(self):
        """Consome mensagens do tópico de pedidos"""
        try:
            self.consumer.subscribe([KafkaConfig.TOPIC_ORDERS])
            
            print("Aguardando pedidos... Pressione Ctrl+C para sair")
            while self.running:
                msg = self.consumer.poll(timeout=1.0)
                
                if msg is None:
                    continue
                    
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        # Fim da partição
                        print(f"Fim da partição alcançado {msg.topic()} [{msg.partition()}] @ {msg.offset()}")
                    elif msg.error():
                        raise KafkaException(msg.error())
                else:
                    # Processa a mensagem recebida
                    try:
                        order = json.loads(msg.value())
                        self.process_order(order)
                        
                        # Confirma o processamento da mensagem
                        self.consumer.commit(asynchronous=False)
                        
                    except json.JSONDecodeError as e:
                        print(f"Erro ao decodificar mensagem: {e}")
                    except Exception as e:
                        print(f"Erro ao processar mensagem: {e}")
                        
        except KeyboardInterrupt:
            print("\nInterrupção do teclado detectada...")
        finally:
            # Fecha o consumidor
            self.consumer.close()
            print("Consumidor finalizado.")
    
    def process_order(self, order):
        """Processa um pedido recebido"""
        print("\n" + "="*50)
        print("NOVO PEDIDO RECEBIDO")
        print("="*50)
        print(f"Pedido ID: {order['order_id']}")
        print(f"Cliente: {order.get('customer_id', 'N/A')}")
        print(f"Produto: {order['product_name']} (ID: {order['product_id']})")
        print(f"Quantidade: {order['quantity']}")
        print(f"Preço unitário: R$ {order['unit_price']:.2f}")
        print(f"Total: R$ {order['total_price']:.2f}")
        print(f"Status: {order['status'].upper()}")
        print(f"Método de pagamento: {order['payment_method'].upper()}")
        print(f"Data do pedido: {order['order_date']}")
        print("="*50 + "\n")

if __name__ == "__main__":
    consumer = SalesConsumer()
    consumer.consume_orders()
