-- Runs automatically on first postgres container start

CREATE TABLE IF NOT EXISTS stock_prices (
    id         SERIAL PRIMARY KEY,
    symbol     VARCHAR(10)    NOT NULL,
    price      NUMERIC(10, 2) NOT NULL,
    event_time TIMESTAMP      NOT NULL DEFAULT NOW()
);

INSERT INTO stock_prices (symbol, price, event_time) VALUES
    ('ACME', 100.00, '2024-01-01 10:00:00'),
    ('ACME',  95.00, '2024-01-01 10:00:01'),
    ('ACME',  88.00, '2024-01-01 10:00:02'),
    ('ACME',  93.00, '2024-01-01 10:00:03'),
    ('ACME', 102.00, '2024-01-01 10:00:04'),
    ('ACME', 100.00, '2024-01-01 10:00:05'),
    ('ACME',  91.00, '2024-01-01 10:00:06'),
    ('ACME',  85.00, '2024-01-01 10:00:07'),
    ('ACME',  98.00, '2024-01-01 10:00:08'),
    ('ACME', 105.00, '2024-01-01 10:00:09');