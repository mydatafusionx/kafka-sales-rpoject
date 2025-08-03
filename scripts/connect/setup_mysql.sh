#!/bin/bash

# Script para configurar o ambiente MySQL e criar tabelas iniciais

echo "Aguardando o MySQL iniciar..."
until mysqladmin ping -h localhost -u root -prootpassword --silent; do
    echo "Aguardando conexão com o MySQL..."
    sleep 1
done

# Criação das tabelas no MySQL
echo "Criando tabelas no MySQL..."
mysql -h localhost -u root -prootpassword sales_db <<EOF
-- Tabela de clientes
CREATE TABLE IF NOT EXISTS customers (
    id VARCHAR(36) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    email VARCHAR(255) UNIQUE NOT NULL,
    phone VARCHAR(50),
    registration_date DATETIME,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de produtos
CREATE TABLE IF NOT EXISTS products (
    id INT PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    category VARCHAR(100),
    price DECIMAL(10, 2) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabela de pedidos
CREATE TABLE IF NOT EXISTS orders (
    id INT PRIMARY KEY,
    customer_id VARCHAR(36) NOT NULL,
    product_id INT NOT NULL,
    quantity INT NOT NULL,
    unit_price DECIMAL(10, 2) NOT NULL,
    total_price DECIMAL(10, 2) NOT NULL,
    status VARCHAR(50) NOT NULL,
    payment_method VARCHAR(50) NOT NULL,
    order_date DATETIME NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (customer_id) REFERENCES customers(id),
    FOREIGN KEY (product_id) REFERENCES products(id)
);

-- Inserir produtos iniciais
INSERT IGNORE INTO products (id, name, category, price) VALUES
(1, 'Notebook Gamer', 'Eletrônicos', 4500.00),
(2, 'Smartphone', 'Eletrônicos', 2500.00),
(3, 'Fone Bluetooth', 'Acessórios', 299.90),
(4, 'Mesa Digitalizadora', 'Informática', 899.90),
(5, 'Teclado Mecânico', 'Acessórios', 599.90);

-- Criar usuário para o Kafka Connect
CREATE USER IF NOT EXISTS 'kafka'@'%' IDENTIFIED BY 'kafkapassword';
GRANT ALL PRIVILEGES ON sales_db.* TO 'kafka'@'%';
FLUSH PRIVILEGES;
EOF

echo "Configuração do MySQL concluída!"
