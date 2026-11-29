CREATE SCHEMA IF NOT EXISTS etl;

-- Таблица товаров
CREATE TABLE IF NOT EXISTS etl.products (
    id INTEGER PRIMARY KEY,
    title TEXT NOT NULL,
    description TEXT,
    category TEXT,
    price NUMERIC(10, 2),
    rating NUMERIC(4, 2),
    stock INTEGER,
    brand TEXT,
    sku TEXT,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);