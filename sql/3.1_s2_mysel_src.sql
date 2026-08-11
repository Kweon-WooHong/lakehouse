USE shop;
CREATE TABLE customers (
  customer_id   INT PRIMARY KEY,
  name          VARCHAR(100),
  email         VARCHAR(200),
  grade         VARCHAR(10),
  city          VARCHAR(50),
  updated_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

INSERT INTO customers VALUES
 (1,'김철수','chulsoo@example.com','GOLD','서울',NOW()),
 (2,'이영희','younghee@example.com','SILVER','부산',NOW()),
 (3,'박민수','minsoo@example.com','BRONZE','대구',NOW());

COMMIT;


-- root 계정에서 실행
-- Debezium CDC 전용 계정
CREATE USER 'dbz'@'%' IDENTIFIED BY 'dbzpass';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'dbz'@'%';
FLUSH PRIVILEGES;