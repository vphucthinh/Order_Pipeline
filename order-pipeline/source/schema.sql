-- The shop's own tables (OLTP). This is the system our pipeline is not allowed to disturb.
CREATE TABLE customers (
    customer_id text PRIMARY KEY,           -- Olist makes a new customer_id for every order
    person_id   text NOT NULL,              -- the same person keeps this one
    city        text,
    state       text
);
CREATE TABLE sellers (
    seller_id text PRIMARY KEY,
    city      text,
    state     text
);
CREATE TABLE products (
    product_id text PRIMARY KEY,
    category   text,                        -- English name, empty for some products
    weight_g   int
);
CREATE TABLE orders (
    order_id     text PRIMARY KEY,
    customer_id  text NOT NULL REFERENCES customers,
    status       text NOT NULL,             -- created, approved, shipped, delivered, canceled, unavailable
    purchased_at timestamp NOT NULL,
    approved_at  timestamp,
    shipped_at   timestamp,
    delivered_at timestamp,
    promised_on  date NOT NULL,             -- the delivery date shown to the customer
    changed_at   timestamp NOT NULL,        -- the shop's own time of the last change
    updated_at   timestamptz NOT NULL DEFAULT clock_timestamp()      -- real time, used to measure the delay
);
CREATE TABLE order_items (
    order_id   text NOT NULL REFERENCES orders,
    item_no    int  NOT NULL,
    product_id text NOT NULL REFERENCES products,
    seller_id  text NOT NULL REFERENCES sellers,
    price      numeric(10, 2) NOT NULL,     -- BRL
    freight    numeric(10, 2) NOT NULL,
    PRIMARY KEY (order_id, item_no)
);
CREATE TABLE order_payments (
    order_id     text NOT NULL REFERENCES orders,
    payment_no   int  NOT NULL,
    type         text NOT NULL,
    installments int  NOT NULL,
    value        numeric(10, 2) NOT NULL,
    PRIMARY KEY (order_id, payment_no)
);

-- What day it is in the shop
CREATE TABLE shop_clock (only_row bool PRIMARY KEY DEFAULT true CHECK (only_row), today date NOT NULL);

-- The public dataset. The simulator plays it back day by day. Debezium does not read this schema.
CREATE SCHEMA replay;
CREATE TABLE replay.orders    (LIKE orders);
CREATE TABLE replay.customers (LIKE customers INCLUDING INDEXES);
CREATE TABLE replay.items     (LIKE order_items INCLUDING INDEXES);
CREATE TABLE replay.payments  (LIKE order_payments INCLUDING INDEXES);
CREATE TABLE replay.events    (order_id text, at timestamp, status text, PRIMARY KEY (order_id, at));
ALTER TABLE replay.orders ADD PRIMARY KEY (order_id);
CREATE INDEX ON replay.events (at);

-- The list of tables that leave the database as a stream of changes
CREATE PUBLICATION dbz_publication FOR TABLE customers, sellers, products, orders, order_items, order_payments;
