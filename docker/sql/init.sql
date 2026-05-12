-- Tables that Flink writes aggregated results into

-- Per-country totals in 1-minute tumbling windows
CREATE TABLE IF NOT EXISTS country_window_totals (
    country       VARCHAR(100)   NOT NULL,
    window_start  TIMESTAMP      NOT NULL,
    window_end    TIMESTAMP      NOT NULL,
    total_amount  NUMERIC(14, 2) NOT NULL,
    num_purchases BIGINT         NOT NULL,
    avg_amount    NUMERIC(14, 2) NOT NULL,
    PRIMARY KEY (country, window_end)
);

-- Per-category totals in 1-minute tumbling windows
CREATE TABLE IF NOT EXISTS category_window_totals (
    category      VARCHAR(100)   NOT NULL,
    window_start  TIMESTAMP      NOT NULL,
    window_end    TIMESTAMP      NOT NULL,
    total_amount  NUMERIC(14, 2) NOT NULL,
    num_purchases BIGINT         NOT NULL,
    PRIMARY KEY (category, window_end)
);

-- High-value purchase alerts (amount > 500)
CREATE TABLE IF NOT EXISTS high_value_alerts (
    purchase_id  VARCHAR(50)    NOT NULL PRIMARY KEY,
    user_id      VARCHAR(50)    NOT NULL,
    amount       NUMERIC(14, 2) NOT NULL,
    country      VARCHAR(100)   NOT NULL,
    category     VARCHAR(100)   NOT NULL,
    event_time   TIMESTAMP      NOT NULL,
    alerted_at   TIMESTAMP      NOT NULL DEFAULT NOW()
);

-- Convenience view for quick inspection
CREATE OR REPLACE VIEW recent_country_totals AS
SELECT
    country,
    window_end,
    total_amount,
    num_purchases,
    avg_amount
FROM country_window_totals
ORDER BY window_end DESC, total_amount DESC
LIMIT 50;
