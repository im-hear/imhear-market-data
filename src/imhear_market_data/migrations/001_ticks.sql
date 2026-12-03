CREATE TABLE IF NOT EXISTS ticks (
    event_id CHAR(64) PRIMARY KEY,
    fingerprint CHAR(64) NOT NULL,
    dataset VARCHAR(64) NOT NULL,
    symbol CHAR(6) NOT NULL,
    event_time DATETIME(6) NOT NULL,
    received_at DATETIME(6) NOT NULL,
    cumulative_volume BIGINT NOT NULL,
    price DECIMAL(20,0) NOT NULL,
    volume BIGINT NOT NULL,
    payload JSON NOT NULL,
    INDEX ticks_time (dataset, symbol, event_time)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS bars (
    dataset VARCHAR(64) NOT NULL,
    symbol CHAR(6) NOT NULL,
    minute DATETIME NOT NULL,
    open_price DECIMAL(20,0),
    high_price DECIMAL(20,0),
    low_price DECIMAL(20,0),
    close_price DECIMAL(20,0),
    volume BIGINT NOT NULL DEFAULT 0,
    first_time DATETIME(6),
    first_cumulative BIGINT,
    last_time DATETIME(6),
    last_cumulative BIGINT,
    version BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (dataset, symbol, minute)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS outbox (
    event_id CHAR(64) PRIMARY KEY,
    dataset VARCHAR(64) NOT NULL,
    symbol CHAR(6) NOT NULL,
    payload JSON NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    sent_at DATETIME(6),
    INDEX outbox_pending (dataset, sent_at, created_at)
) ENGINE=InnoDB;
