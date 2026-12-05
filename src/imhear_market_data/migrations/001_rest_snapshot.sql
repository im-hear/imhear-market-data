CREATE TABLE IF NOT EXISTS market_rest_quotes (
    dataset VARCHAR(64) NOT NULL,
    symbol CHAR(6) NOT NULL,
    payload JSON NOT NULL,
    PRIMARY KEY (dataset, symbol)
);
CREATE TABLE IF NOT EXISTS market_rest_bars (
    dataset VARCHAR(64) NOT NULL,
    symbol CHAR(6) NOT NULL,
    minute DATETIME NOT NULL,
    payload JSON NOT NULL,
    PRIMARY KEY (dataset, symbol, minute)
);
