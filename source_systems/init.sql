
CREATE SCHEMA IF NOT EXISTS doordash;

CREATE TABLE IF NOT EXISTS doordash.customers (
    customer_id BIGINT PRIMARY KEY,
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    email VARCHAR(255),
    phone VARCHAR(30),
    city VARCHAR(100),
    state VARCHAR(100),
    postal_code VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS doordash.restaurants (
    restaurant_id BIGINT PRIMARY KEY,
    restaurant_name VARCHAR(200),
    cuisine VARCHAR(100),
    city VARCHAR(100),
    state VARCHAR(100),
    rating NUMERIC(3,2),
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS doordash.drivers (
    driver_id BIGINT PRIMARY KEY,
    driver_name VARCHAR(200),
    city VARCHAR(100),
    vehicle_type VARCHAR(50),
    is_available BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS doordash.orders (
    order_id BIGINT PRIMARY KEY,
    customer_id BIGINT REFERENCES doordash.customers(customer_id),
    restaurant_id BIGINT REFERENCES doordash.restaurants(restaurant_id),
    driver_id BIGINT REFERENCES doordash.drivers(driver_id),
    order_amount NUMERIC(12,2),
    delivery_fee NUMERIC(10,2),
    discount NUMERIC(10,2),
    order_status VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS doordash.payments (
    payment_id BIGINT PRIMARY KEY,
    order_id BIGINT REFERENCES doordash.orders(order_id),
    payment_method VARCHAR(50),
    payment_amount NUMERIC(12,2),
    payment_status VARCHAR(50),
    transaction_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS doordash.order_events (
    event_id VARCHAR(100) PRIMARY KEY,
    order_id BIGINT,
    event_type VARCHAR(100),
    event_timestamp TIMESTAMP,
    sequence_number BIGINT,
    payload JSONB
);

CREATE INDEX IF NOT EXISTS idx_orders_customer
ON doordash.orders(customer_id);

CREATE INDEX IF NOT EXISTS idx_orders_restaurant
ON doordash.orders(restaurant_id);

CREATE INDEX IF NOT EXISTS idx_orders_created
ON doordash.orders(created_at);
