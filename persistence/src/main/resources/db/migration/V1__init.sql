CREATE TABLE product_stock (
    sku      VARCHAR(64) PRIMARY KEY,
    quantity INTEGER NOT NULL
);

CREATE TABLE kafka_offset (
    id           VARCHAR(200) PRIMARY KEY,
    topic        VARCHAR(200) NOT NULL,
    partition_no INTEGER      NOT NULL,
    next_offset  BIGINT       NOT NULL
);

-- Déduplication : l'outbox garantit « au moins une fois », pas « exactement une fois »
CREATE TABLE processed_event (
    event_id     VARCHAR(64) PRIMARY KEY,
    processed_at TIMESTAMP NOT NULL DEFAULT now()
);
