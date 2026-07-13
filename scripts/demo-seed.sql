CREATE TABLE IF NOT EXISTS items (
    id INT PRIMARY KEY AUTO_INCREMENT,
    val VARCHAR(100)
);

INSERT INTO items (val) VALUES ('hello'), ('world');
