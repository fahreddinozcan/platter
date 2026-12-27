SET NAMES utf8mb4;
CREATE TABLE dishes (id INT PRIMARY KEY, name VARCHAR(60) NOT NULL, icon VARCHAR(8) NOT NULL, price_cents INT NOT NULL, cook_seconds INT NOT NULL) CHARACTER SET utf8mb4;
INSERT INTO dishes VALUES
  (1, 'Margherita', '🍕', 1150, 4), (2, 'Ramen', '🍜', 1390, 5), (3, 'Falafel wrap', '🌯', 890, 2),
  (4, 'Sushi box', '🍣', 1850, 4), (5, 'Burger', '🍔', 1290, 3), (6, 'Green curry', '🍛', 1420, 5),
  (7, 'Caesar salad', '🥗', 980, 2), (8, 'Cheesecake', '🍰', 650, 2);
CREATE TABLE orders (
  id CHAR(8) PRIMARY KEY, customer VARCHAR(60) NOT NULL, dish_id INT NOT NULL, dish VARCHAR(60) NOT NULL, icon VARCHAR(8) NOT NULL,
  price_cents INT NOT NULL, state VARCHAR(12) NOT NULL, courier VARCHAR(30) NOT NULL DEFAULT '',
  placed_at BIGINT NOT NULL, changed_at BIGINT NOT NULL, INDEX (placed_at)) CHARACTER SET utf8mb4;
