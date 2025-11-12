-- Airflow용 MySQL 데이터베이스 및 사용자 설정

-- 데이터베이스 생성
CREATE DATABASE IF NOT EXISTS airflow CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- 사용자 생성 및 권한 부여
CREATE USER IF NOT EXISTS 'airflow'@'%' IDENTIFIED BY 'airflow';
GRANT ALL PRIVILEGES ON airflow.* TO 'airflow'@'%';
FLUSH PRIVILEGES;

-- 설정 확인
SHOW DATABASES;
SELECT User, Host FROM mysql.user WHERE User = 'airflow';

-- =============================================================================
-- 금융 테스트 테이블 (중간 복잡도)
-- =============================================================================

CREATE DATABASE IF NOT EXISTS airflow;
USE airflow;

-- 1. 주식 데이터
CREATE TABLE IF NOT EXISTS stock_prices (
                                            id INT AUTO_INCREMENT PRIMARY KEY,
                                            symbol VARCHAR(10) NOT NULL,
    price DECIMAL(8,2) NOT NULL,
    volume INT NOT NULL,
    trade_date DATE NOT NULL,
    INDEX idx_symbol_date (symbol, trade_date)
    );

-- 2. 거래 내역
CREATE TABLE IF NOT EXISTS user_trades (
                                           id INT AUTO_INCREMENT PRIMARY KEY,
                                           user_id INT NOT NULL,
                                           symbol VARCHAR(10) NOT NULL,
    trade_type ENUM('BUY', 'SELL') NOT NULL,
    quantity INT NOT NULL,
    price DECIMAL(8,2) NOT NULL,
    trade_date DATETIME NOT NULL
    );

-- 3. 일일 요약 (ETL 결과 저장용)
CREATE TABLE IF NOT EXISTS daily_stats (
                                           id INT AUTO_INCREMENT PRIMARY KEY,
                                           symbol VARCHAR(10) NOT NULL,
    summary_date DATE NOT NULL,
    avg_price DECIMAL(8,2),
    total_volume BIGINT,
    trade_count INT,
    UNIQUE KEY uk_symbol_date (symbol, summary_date)
    );

-- =============================================================================
-- 테스트 데이터 생성
-- =============================================================================

-- 1. 주식 데이터 생성 (5년, 50개 종목 = 약 91,250건)
INSERT INTO stock_prices (symbol, price, volume, trade_date)
SELECT
    CASE (n % 50)
        WHEN 0 THEN 'AAPL' WHEN 1 THEN 'GOOGL' WHEN 2 THEN 'MSFT' WHEN 3 THEN 'AMZN' WHEN 4 THEN 'TSLA'
        WHEN 5 THEN 'META' WHEN 6 THEN 'NVDA' WHEN 7 THEN 'NFLX' WHEN 8 THEN 'AMD' WHEN 9 THEN 'INTC'
        WHEN 10 THEN 'CRM' WHEN 11 THEN 'ORCL' WHEN 12 THEN 'ADBE' WHEN 13 THEN 'PYPL' WHEN 14 THEN 'UBER'
        WHEN 15 THEN 'SPOT' WHEN 16 THEN 'ZOOM' WHEN 17 THEN 'SHOP' WHEN 18 THEN 'SQ' WHEN 19 THEN 'ROKU'
        WHEN 20 THEN 'TWLO' WHEN 21 THEN 'OKTA' WHEN 22 THEN 'SNOW' WHEN 23 THEN 'PLTR' WHEN 24 THEN 'COIN'
        WHEN 25 THEN 'JPM' WHEN 26 THEN 'BAC' WHEN 27 THEN 'WFC' WHEN 28 THEN 'GS' WHEN 29 THEN 'MS'
        WHEN 30 THEN 'V' WHEN 31 THEN 'MA' WHEN 32 THEN 'DIS' WHEN 33 THEN 'KO' WHEN 34 THEN 'PFE'
        WHEN 35 THEN 'JNJ' WHEN 36 THEN 'WMT' WHEN 37 THEN 'HD' WHEN 38 THEN 'MCD' WHEN 39 THEN 'NKE'
        WHEN 40 THEN 'BA' WHEN 41 THEN 'CAT' WHEN 42 THEN 'MMM' WHEN 43 THEN 'IBM' WHEN 44 THEN 'GE'
        WHEN 45 THEN 'F' WHEN 46 THEN 'GM' WHEN 47 THEN 'T' WHEN 48 THEN 'VZ' ELSE 'XOM'
        END as symbol,
    ROUND(10 + (RAND() * 990), 2) as price,
    FLOOR(1000 + (RAND() * 999000)) as volume,
    DATE_SUB(CURDATE(), INTERVAL (n DIV 50) DAY) as trade_date
FROM (
         SELECT a.n + b.n*10 + c.n*100 + d.n*1000 + e.n*10000 as n
         FROM
             (SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4
              UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) a
                 CROSS JOIN
             (SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4
              UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) b
                 CROSS JOIN
             (SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4
              UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) c
                 CROSS JOIN
             (SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4
              UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) d
                 CROSS JOIN
             (SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4
              UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) e
         WHERE a.n + b.n*10 + c.n*100 + d.n*1000 + e.n*10000 < 91250
     ) numbers;

-- 2. 거래 데이터 생성 (1,000,000건 = 100만건)
INSERT INTO user_trades (user_id, symbol, trade_type, quantity, price, trade_date)
SELECT
    (n % 10000) + 1 as user_id,
    CASE (n % 50)
        WHEN 0 THEN 'AAPL' WHEN 1 THEN 'GOOGL' WHEN 2 THEN 'MSFT' WHEN 3 THEN 'AMZN' WHEN 4 THEN 'TSLA'
        WHEN 5 THEN 'META' WHEN 6 THEN 'NVDA' WHEN 7 THEN 'NFLX' WHEN 8 THEN 'AMD' WHEN 9 THEN 'INTC'
        WHEN 10 THEN 'CRM' WHEN 11 THEN 'ORCL' WHEN 12 THEN 'ADBE' WHEN 13 THEN 'PYPL' WHEN 14 THEN 'UBER'
        WHEN 15 THEN 'SPOT' WHEN 16 THEN 'ZOOM' WHEN 17 THEN 'SHOP' WHEN 18 THEN 'SQ' WHEN 19 THEN 'ROKU'
        WHEN 20 THEN 'TWLO' WHEN 21 THEN 'OKTA' WHEN 22 THEN 'SNOW' WHEN 23 THEN 'PLTR' WHEN 24 THEN 'COIN'
        WHEN 25 THEN 'JPM' WHEN 26 THEN 'BAC' WHEN 27 THEN 'WFC' WHEN 28 THEN 'GS' WHEN 29 THEN 'MS'
        WHEN 30 THEN 'V' WHEN 31 THEN 'MA' WHEN 32 THEN 'DIS' WHEN 33 THEN 'KO' WHEN 34 THEN 'PFE'
        WHEN 35 THEN 'JNJ' WHEN 36 THEN 'WMT' WHEN 37 THEN 'HD' WHEN 38 THEN 'MCD' WHEN 39 THEN 'NKE'
        WHEN 40 THEN 'BA' WHEN 41 THEN 'CAT' WHEN 42 THEN 'MMM' WHEN 43 THEN 'IBM' WHEN 44 THEN 'GE'
        WHEN 45 THEN 'F' WHEN 46 THEN 'GM' WHEN 47 THEN 'T' WHEN 48 THEN 'VZ' ELSE 'XOM'
        END as symbol,
    IF(RAND() > 0.5, 'BUY', 'SELL') as trade_type,
    FLOOR(1 + (RAND() * 1000)) as quantity,
    ROUND(10 + (RAND() * 990), 2) as price,
    DATE_SUB(NOW(), INTERVAL FLOOR(RAND() * 1825) DAY) as trade_date
FROM (
         SELECT a.n + b.n*10 + c.n*100 + d.n*1000 + e.n*10000 + f.n*100000 as n
         FROM
             (SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4
              UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) a
                 CROSS JOIN
             (SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4
              UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) b
                 CROSS JOIN
             (SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4
              UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) c
                 CROSS JOIN
             (SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4
              UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) d
                 CROSS JOIN
             (SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4
              UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) e
                 CROSS JOIN
             (SELECT 0 n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4
              UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) f
         WHERE a.n + b.n*10 + c.n*100 + d.n*1000 + e.n*10000 + f.n*100000 < 1000000
     ) numbers;

-- 데이터 확인
SELECT 'stock_prices' as table_name, COUNT(*) as count FROM stock_prices
UNION ALL
SELECT 'user_trades' as table_name, COUNT(*) as count FROM user_trades
UNION ALL
SELECT 'daily_stats' as table_name, COUNT(*) as count FROM daily_stats;