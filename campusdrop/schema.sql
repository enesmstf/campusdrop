-- ============================================================================
-- CampusDrop veritabanı şeması (PostgreSQL) — 10 tablo, 1 trigger, 2 view, 3 indeks
-- İlk kurulum:  psql -h localhost -U campususer -d campusdrop -f schema.sql
-- DİKKAT: Bu dosya yalnızca oluşturur, silmez. Sıfırlamak için önce drop_all.sql çalıştırılır.
-- ============================================================================

-- 1. ROLES (Strong Entity - Referans rol tablosu)
CREATE TABLE roles (
    id SERIAL PRIMARY KEY,
    role_name VARCHAR(30) UNIQUE NOT NULL            -- 'student', 'seller', 'admin'
);

-- 2. USERS (Strong Entity)
--    'age' türetilmiş (derived) özniteliktir: saklanmaz, vw_user_profiles görünümünde birth_year'dan hesaplanır.
CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    role_id INT NOT NULL REFERENCES roles(id) DEFAULT 1,
    username VARCHAR(50) UNIQUE NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    password_hash TEXT NOT NULL,                     -- pbkdf2_sha256$iterasyon$tuz$özet
    birth_year INT NOT NULL DEFAULT 2003 CHECK (birth_year BETWEEN 1900 AND 2100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 3. WALLETS (Weak Entity - Users ile 1:1). CHECK kısıtları bakiyenin eksiye düşmesini veritabanı seviyesinde engeller.
CREATE TABLE wallets (
    user_id INT PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    available_balance NUMERIC(10, 2) NOT NULL DEFAULT 2500.00 CHECK (available_balance >= 0),
    locked_balance    NUMERIC(10, 2) NOT NULL DEFAULT 0.00    CHECK (locked_balance >= 0)
);

-- 4. CATEGORIES (Strong Entity)
CREATE TABLE categories (
    id SERIAL PRIMARY KEY,
    name VARCHAR(80) UNIQUE NOT NULL
);

-- 5. AUCTIONS (Strong Entity - Users 1:N). Hem açık artırma hem Flash Drop ilanlarını tutar.
CREATE TABLE auctions (
    id SERIAL PRIMARY KEY,
    seller_id INT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    category_id INT NOT NULL REFERENCES categories(id),
    title VARCHAR(150) NOT NULL,
    description TEXT,
    sale_type VARCHAR(20) NOT NULL DEFAULT 'AUCTION' CHECK (sale_type IN ('AUCTION', 'FLASH_DROP')),
    start_price   NUMERIC(10, 2) NOT NULL CHECK (start_price > 0),
    current_price NUMERIC(10, 2) NOT NULL CHECK (current_price > 0),
    stock_count INT NOT NULL DEFAULT 1 CHECK (stock_count >= 0),
    end_time TIMESTAMP NOT NULL,                     -- sunucu saat diliminde (yerel) zaman damgası
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'COMPLETED', 'CANCELLED'))
);

-- 6. AUCTION_IMAGES (Multivalued Attribute Tablosu - bir ilana çok fotoğraf)
CREATE TABLE auction_images (
    id SERIAL PRIMARY KEY,
    auction_id INT NOT NULL REFERENCES auctions(id) ON DELETE CASCADE,
    image_url TEXT NOT NULL
);

-- 7. BIDS (Weak Entity - Auctions 1:N). Uygulama yalnızca kabul edilen teklifleri yazar;
--    QUEUED ve REJECTED durumları bellekteki kuyruk/sonuç önbelleğinde yaşar.
CREATE TABLE bids (
    id SERIAL PRIMARY KEY,
    auction_id INT NOT NULL REFERENCES auctions(id) ON DELETE CASCADE,
    user_id INT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    bid_amount NUMERIC(10, 2) NOT NULL CHECK (bid_amount > 0),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR(20) NOT NULL DEFAULT 'QUEUED' CHECK (status IN ('QUEUED', 'ACCEPTED', 'OUTBID', 'REJECTED', 'WINNER'))
);

-- 8. ORDERS (Strong Entity). Açık artırmada ilan başına tek sipariş, Flash Drop'ta alıcı başına tek sipariş.
CREATE TABLE orders (
    id SERIAL PRIMARY KEY,
    auction_id INT NOT NULL REFERENCES auctions(id) ON DELETE CASCADE,
    buyer_id   INT NOT NULL REFERENCES users(id),
    seller_id  INT NOT NULL REFERENCES users(id),
    final_price NUMERIC(10, 2) NOT NULL,
    ordered_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (auction_id, buyer_id)
);

-- 9. WALLET_TRANSACTIONS (Audit Log)
CREATE TABLE wallet_transactions (
    id SERIAL PRIMARY KEY,
    user_id INT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    auction_id INT REFERENCES auctions(id) ON DELETE SET NULL,
    tx_type VARCHAR(30) NOT NULL
        CHECK (tx_type IN ('DEPOSIT', 'ESCROW_LOCK', 'ESCROW_RELEASE', 'SETTLEMENT', 'FLASH_PURCHASE', 'SALE_INCOME')),
    amount NUMERIC(10, 2) NOT NULL,
    description TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 10. WATCHLISTS (Associative Entity - Users M:N Auctions)
CREATE TABLE watchlists (
    user_id INT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    auction_id INT NOT NULL REFERENCES auctions(id) ON DELETE CASCADE,
    added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, auction_id)
);

-- İNDEKSLER: sık çalışan sorgular için
CREATE INDEX idx_auctions_status_end   ON auctions (status, end_time);               -- süresi dolanları bulma
CREATE INDEX idx_bids_auction_status   ON bids (auction_id, status, bid_amount DESC); -- en yüksek kabul edilen teklif
CREATE INDEX idx_wallet_tx_user_time   ON wallet_transactions (user_id, created_at DESC);

-- TRIGGER: kabul edilen bir teklif eklenince ilanın güncel fiyatını günceller ve ESCROW_LOCK kaydı düşer.
CREATE OR REPLACE FUNCTION fn_on_bid_accepted()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.status = 'ACCEPTED' THEN
        UPDATE auctions
        SET current_price = NEW.bid_amount
        WHERE id = NEW.auction_id AND sale_type = 'AUCTION';

        INSERT INTO wallet_transactions (user_id, auction_id, tx_type, amount, description)
        VALUES (NEW.user_id, NEW.auction_id, 'ESCROW_LOCK', NEW.bid_amount,
                'Teklif onaylandi ve bakiye bloke edildi (Trigger).');
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_after_bid_accepted
AFTER INSERT ON bids
FOR EACH ROW
EXECUTE FUNCTION fn_on_bid_accepted();

-- VIEW 1: Haftanın kazananları (orders + auctions + categories + users JOIN) — açık artırma ve Flash Drop satışları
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

-- VIEW 2: Kullanıcı profili — türetilmiş 'age' burada hesaplanır (parola özeti dışarı verilmez)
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

-- REFERANS VERİLERİ (kullanıcılar ve demo ilanlar için init_db.py kullanılır)
INSERT INTO roles (role_name) VALUES ('student'), ('seller'), ('admin');

INSERT INTO categories (name) VALUES
('Ders Kitaplari & Notlar'),
('Gelistirme Kartlari (FPGA/Arduino)'),
('Lab Ekipmanlari'),
('Elektronik & Bilgisayar'),
('Kampus Etkinlik & Kupon');
