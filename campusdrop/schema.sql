-- ============================================================================
-- CampusDrop Database Schema (PostgreSQL) - 10 tables, 1 trigger, 2 views
-- Initial setup: psql -h localhost -U campususer -d campusdrop -f schema.sql
-- Note: This script only creates objects. Run drop_all.sql first to reset.
-- ============================================================================

-- 1. ROLES (Reference table)
CREATE TABLE roles (
    id SERIAL PRIMARY KEY,
    role_name VARCHAR(30) UNIQUE NOT NULL
        CHECK (role_name IN ('student', 'seller', 'admin'))
);

-- 2. USERS
--    age is a derived attribute: computed from birth_year in vw_user_profiles.
CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    role_id INT NOT NULL REFERENCES roles(id) ON DELETE RESTRICT DEFAULT 1,
    username VARCHAR(50) UNIQUE NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    password_hash TEXT NOT NULL,                     -- pbkdf2_sha256$iterations$salt$digest
    birth_year INT NOT NULL DEFAULT 2003 CHECK (birth_year BETWEEN 1900 AND 2100),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 3. WALLETS (1:1 with users; CHECK constraints prevent negative balances)
CREATE TABLE wallets (
    user_id INT PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    available_balance NUMERIC(10, 2) NOT NULL DEFAULT 2500.00 CHECK (available_balance >= 0),
    locked_balance    NUMERIC(10, 2) NOT NULL DEFAULT 0.00    CHECK (locked_balance >= 0)
);

-- 4. CATEGORIES
CREATE TABLE categories (
    id SERIAL PRIMARY KEY,
    name VARCHAR(80) UNIQUE NOT NULL
);

-- 5. AUCTIONS (Stores both standard auctions and Flash Drop listings)
CREATE TABLE auctions (
    id SERIAL PRIMARY KEY,
    seller_id INT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    category_id INT NOT NULL REFERENCES categories(id) ON DELETE RESTRICT,
    title VARCHAR(150) NOT NULL,
    description TEXT,
    sale_type VARCHAR(20) NOT NULL DEFAULT 'AUCTION'
        CHECK (sale_type IN ('AUCTION', 'FLASH_DROP')),
    start_price   NUMERIC(10, 2) NOT NULL CHECK (start_price > 0),
    current_price NUMERIC(10, 2) NOT NULL CHECK (current_price > 0),
    stock_count INT NOT NULL DEFAULT 1 CHECK (stock_count >= 0),
    end_time TIMESTAMP NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE'
        CHECK (status IN ('ACTIVE', 'COMPLETED', 'CANCELLED'))
);

-- 6. AUCTION_IMAGES (1:N multiple photos per listing)
CREATE TABLE auction_images (
    id SERIAL PRIMARY KEY,
    auction_id INT NOT NULL REFERENCES auctions(id) ON DELETE CASCADE,
    image_url TEXT NOT NULL
);

-- 7. BIDS (1:N with auctions; accepted/outbid/winner bids stored here)
CREATE TABLE bids (
    id SERIAL PRIMARY KEY,
    auction_id INT NOT NULL REFERENCES auctions(id) ON DELETE CASCADE,
    user_id INT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    bid_amount NUMERIC(10, 2) NOT NULL CHECK (bid_amount > 0),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR(20) NOT NULL DEFAULT 'QUEUED'
        CHECK (status IN ('QUEUED', 'ACCEPTED', 'OUTBID', 'REJECTED', 'WINNER'))
);

-- 8. ORDERS (UNIQUE pair limits each buyer to 1 unit per listing)
CREATE TABLE orders (
    id SERIAL PRIMARY KEY,
    auction_id INT NOT NULL REFERENCES auctions(id) ON DELETE CASCADE,
    buyer_id   INT NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
    seller_id  INT NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
    final_price NUMERIC(10, 2) NOT NULL CHECK (final_price > 0),
    ordered_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (auction_id, buyer_id)
);

-- 9. WALLET_TRANSACTIONS (Append-only balance audit log)
CREATE TABLE wallet_transactions (
    id SERIAL PRIMARY KEY,
    user_id INT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    auction_id INT NULL REFERENCES auctions(id) ON DELETE SET NULL,
    tx_type VARCHAR(30) NOT NULL
        CHECK (tx_type IN ('DEPOSIT', 'ESCROW_LOCK', 'ESCROW_RELEASE', 'SETTLEMENT', 'FLASH_PURCHASE', 'SALE_INCOME')),
    amount NUMERIC(10, 2) NOT NULL CHECK (amount > 0),
    description TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 10. WATCHLISTS (Junction table resolving users M:N auctions)
CREATE TABLE watchlists (
    user_id INT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    auction_id INT NOT NULL REFERENCES auctions(id) ON DELETE CASCADE,
    added_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, auction_id)
);

-- Indexes for foreign keys and frequent queries
CREATE INDEX idx_users_role_id             ON users (role_id);
CREATE INDEX idx_auctions_seller_id        ON auctions (seller_id);
CREATE INDEX idx_auctions_category_id      ON auctions (category_id);
CREATE INDEX idx_auctions_status_end       ON auctions (status, end_time);
CREATE INDEX idx_auction_images_auction_id ON auction_images (auction_id);
CREATE INDEX idx_bids_auction_status       ON bids (auction_id, status, bid_amount DESC);
CREATE INDEX idx_bids_user_id              ON bids (user_id);
CREATE INDEX idx_orders_buyer_id           ON orders (buyer_id);
CREATE INDEX idx_orders_seller_id          ON orders (seller_id);
CREATE INDEX idx_wallet_tx_user_time       ON wallet_transactions (user_id, created_at DESC);
CREATE INDEX idx_watchlists_auction_id     ON watchlists (auction_id);

-- Trigger: update current_price and log ESCROW_LOCK when a bid is accepted
CREATE OR REPLACE FUNCTION fn_on_bid_accepted()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.status = 'ACCEPTED' THEN
        UPDATE auctions
        SET current_price = NEW.bid_amount
        WHERE id = NEW.auction_id AND sale_type = 'AUCTION';

        INSERT INTO wallet_transactions (user_id, auction_id, tx_type, amount, description)
        VALUES (NEW.user_id, NEW.auction_id, 'ESCROW_LOCK', NEW.bid_amount,
                'Bid accepted and balance locked (Trigger).');
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_after_bid_accepted
AFTER INSERT ON bids
FOR EACH ROW
EXECUTE FUNCTION fn_on_bid_accepted();

-- View 1: Weekly winners list (completed auction and Flash Drop orders)
CREATE OR REPLACE VIEW vw_weekly_winners AS
SELECT
    o.id            AS order_id,
    a.id            AS auction_id,
    a.title         AS product_title,
    a.sale_type     AS sale_type,
    c.name          AS category_name,
    u.username      AS winner_username,
    s.username      AS seller_username,
    o.final_price   AS final_price,
    o.ordered_at    AS won_at
FROM orders o
JOIN auctions   a ON o.auction_id = a.id
JOIN categories c ON a.category_id = c.id
JOIN users      u ON o.buyer_id = u.id
JOIN users      s ON o.seller_id = s.id;

-- View 2: User profiles with derived age (excludes password_hash)
CREATE OR REPLACE VIEW vw_user_profiles AS
SELECT
    u.id,
    u.username,
    u.email,
    u.role_id,
    r.role_name,
    u.birth_year,
    (EXTRACT(YEAR FROM CURRENT_DATE)::INT - u.birth_year) AS age,
    u.created_at,
    w.available_balance,
    w.locked_balance
FROM users u
JOIN roles   r ON u.role_id = r.id
JOIN wallets w ON w.user_id = u.id;

-- Reference lookup data (users and demo listings are added via init_db.py or 02_seed.sql)
INSERT INTO roles (role_name) VALUES ('student'), ('seller'), ('admin');

INSERT INTO categories (name) VALUES
    ('Textbooks & Notes'),
    ('Development Boards (FPGA/Arduino)'),
    ('Lab Equipment'),
    ('Electronics & Computers'),
    ('Campus Events & Coupons');
