import json
import random
import time
from datetime import datetime, timedelta
from faker import Faker
from confluent_kafka import Producer
from ..config import KafkaConfig

fake = Faker()

class SalesProducer:
    def __init__(self):
        self.producer = Producer(KafkaConfig.PRODUCER_CONFIG)
        self.products = self._generate_products()
        
    def _generate_products(self):
        """Gera uma lista de produtos de exemplo"""
        return [
            {"id": 1, "name": "Notebook Gamer", "category": "Eletrônicos", "price": 4500.00},
            {"id": 2, "name": "Smartphone", "category": "Eletrônicos", "price": 2500.00},
            {"id": 3, "name": "Fone Bluetooth", "category": "Acessórios", "price": 299.90},
            {"id": 4, "name": "Mesa Digitalizadora", "category": "Informática", "price": 899.90},
            {"id": 5, "name": "Teclado Mecânico", "category": "Acessórios", "price": 599.90},
        ]
    
    def _generate_customer(self):
        """Gera dados de cliente falso"""
        return {
            "customer_id": fake.uuid4(),
            "name": fake.name(),
            "email": fake.email(),
            "phone": fake.phone_number(),
            "address": {
                "street": fake.street_address(),
                "city": fake.city(),
                "state": fake.state(),
                "zip_code": fake.zipcode()
            },
            "registration_date": fake.date_time_this_decade().isoformat()
        }
    
    def _generate_order(self, order_id):
        """Gera um pedido falso"""
        customer = self._generate_customer()
        product = random.choice(self.products)
        quantity = random.randint(1, 5)
        
        return {
            "order_id": order_id,
            "customer_id": customer["customer_id"],
            "product_id": product["id"],
            "product_name": product["name"],
            "quantity": quantity,
            "unit_price": product["price"],
            "total_price": product["price"] * quantity,
            "order_date": datetime.now().isoformat(),
            "status": random.choice(["pending", "processing", "completed", "cancelled"]),
            "payment_method": random.choice(["credit_card", "debit_card", "pix", "boleto"]),
            "shipping_address": customer["address"]
        }
    
    def delivery_report(self, err, msg):
        """Chamado uma vez para cada mensagem produzida para indicar o resultado da entrega."""
        if err is not None:
            print(f'Falha ao enviar mensagem: {err}')
        else:
            print(f'Mensagem entregue em {msg.topic()} [{msg.partition()}] @ {msg.offset()}')
    
    def produce_sales_data(self, num_messages=10):
        """Produz dados de vendas simulados"""
        for i in range(1, num_messages + 1):
            # Gera um pedido
            order = self._generate_order(i)
            
            # Envia o pedido para o tópico de pedidos
            self.producer.produce(
                KafkaConfig.TOPIC_ORDERS,
                key=str(order["order_id"]),
                value=json.dumps(order),
                callback=self.delivery_report
            )
            
            # Envia o cliente para o tópico de clientes (se ainda não existir)
            if i % 5 == 0:  # Apenas envia 20% dos clientes para evitar duplicação
                self.producer.produce(
                    KafkaConfig.TOPIC_CUSTOMERS,
                    key=order["customer_id"],
                    value=json.dumps(order)
                )
            
            # Envia os produtos para o tópico de produtos (se ainda não existirem)
            if i == 1:  # Envia todos os produtos apenas uma vez
                for product in self.products:
                    self.producer.produce(
                        KafkaConfig.TOPIC_PRODUCTS,
                        key=str(product["id"]),
                        value=json.dumps(product)
                    )
            
            print(f"Pedido gerado: {order['order_id']} - {order['product_name']} x{order['quantity']}")
            time.sleep(1)  # Simula um atraso entre pedidos
        
        # Aguarda o envio de todas as mensagens
        self.producer.flush()
        print("Produção de dados de vendas concluída!")

if __name__ == "__main__":
    producer = SalesProducer()
    producer.produce_sales_data(num_messages=20)  # Gera 20 pedidos de exemplo
