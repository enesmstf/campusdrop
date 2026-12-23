-- DİKKAT: Tüm CampusDrop tablolarını ve verilerini siler. Canlı veritabanında KULLANMAYIN.
-- Yalnızca geliştirme/test veritabanını sıfırlamak içindir. Sonrasında schema.sql çalıştırılır.
DROP VIEW IF EXISTS vw_user_profiles;
DROP VIEW IF EXISTS vw_weekly_winners;
DROP TABLE IF EXISTS watchlists CASCADE;
DROP TABLE IF EXISTS wallet_transactions CASCADE;
DROP TABLE IF EXISTS orders CASCADE;
DROP TABLE IF EXISTS bids CASCADE;
DROP TABLE IF EXISTS auction_images CASCADE;
DROP TABLE IF EXISTS auctions CASCADE;
DROP TABLE IF EXISTS categories CASCADE;
DROP TABLE IF EXISTS wallets CASCADE;
DROP TABLE IF EXISTS users CASCADE;
DROP TABLE IF EXISTS roles CASCADE;
DROP FUNCTION IF EXISTS fn_on_bid_accepted() CASCADE;
