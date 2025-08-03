class KafkaConfig:
    BOOTSTRAP_SERVERS = 'localhost:9092'
    SCHEMA_REGISTRY_URL = 'http://localhost:8081'
    
    # Tópicos
    TOPIC_ORDERS = 'sales.orders'
    TOPIC_CUSTOMERS = 'sales.customers'
    TOPIC_PRODUCTS = 'sales.products'
    TOPIC_ENRICHED_ORDERS = 'sales.enriched_orders'
    
    # Configurações do produtor
    PRODUCER_CONFIG = {
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'client.id': 'sales-producer',
        'acks': 'all',
        'retries': 3,
        'enable.idempotence': True
    }
    
    # Configurações do consumidor
    CONSUMER_CONFIG = {
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'group.id': 'sales-group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False
    }
