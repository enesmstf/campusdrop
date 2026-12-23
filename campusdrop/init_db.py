"""
Başlangıç verisi: yönetici hesabı ve (isteğe bağlı) demo kullanıcılar/ilanlar.

Kullanım (şema yüklendikten sonra):
    ADMIN_PASSWORD='en-az-8-karakter' python init_db.py
    ADMIN_PASSWORD='...' DEMO_PASSWORD='...' python init_db.py --demo

Parolalar kodda ve schema.sql içinde tutulmaz; ortam değişkeninden okunur ve tuzlu PBKDF2 ile saklanır.
Betik tekrar çalıştırılabilir: mevcut kullanıcılar ve ilanlar atlanır.
"""
import os
import sys

from main import get_db, hash_password

DEMO_USERS = [
    # (kullanıcı adı, e-posta, doğum yılı, başlangıç bakiyesi)
    ("oguzhan", "oguzhan@campus.edu", 2001, "5000.00"),
    ("enes", "enes@campus.edu", 2002, "5000.00"),
    ("zeynep_cs", "zeynep@campus.edu", 2003, "4000.00"),
]

# (satıcı, kategori adı, başlık, açıklama, tür, fiyat, stok, süre_dk, görsel)
DEMO_AUCTIONS = [
    ("oguzhan", 'Laboratory Equipment', 'Rigol Oscilloscope (Lightly Used)',
     '100 MHz, 2-channel digital oscilloscope. Comes with probes and adapter.', 'AUCTION', "500.00", 1, 180, '/static/demo/oscilloscope.svg'),
    ("enes", 'Development Boards (FPGA/Arduino)', 'Basys 3 FPGA Development Board',
     'It was used for the Digital Design course. It works without any problems.', 'AUCTION', "1200.00", 1, 1440, '/static/demo/fpga.svg'),
    ("oguzhan", 'Campus Events & Coupons', 'Cafeteria Discount Coupon (Flash Drop)',
     'Cafeteria coupon with a 50% discount, exclusive to only 5 people. 1 per person.', "FLASH_DROP", "50.00", 5, 1440, '/static/demo/coupon.svg'),
    ("zeynep_cs", 'Textbooks & Notes', 'Database Systems Textbook',
     "There are no notes on it. It's clean.", 'AUCTION', "150.00", 1, 720, '/static/demo/book.svg'),
]


def main():
    admin_password = os.getenv('Admin Password', "")
    if len(admin_password) < 8:
        sys.exit('The ADMIN_PASSWORD environment variable (at least 8 characters) is required.')
    demo = "--demo" in sys.argv
    demo_password = os.getenv("DEMO_PASSWORD", "")
    if demo and len(demo_password) < 6:
        sys.exit('--The DEMO_PASSWORD environment variable (at least 6 characters) is required for the demo.')

    conn = get_db()
    cur = conn.cursor()

    def ensure_user(username, email, role_name, birth_year, balance, password):
        cur.execute("SELECT id FROM users WHERE username = %s;", (username,))
        row = cur.fetchone()
        if row:
            return row['id'], False
        cur.execute("""
            INSERT INTO users (role_id, username, email, password_hash, birth_year)
            VALUES ((SELECT id FROM roles WHERE role_name = %s), %s, %s, %s, %s) RETURNING id;
        """, (role_name, username, email, hash_password(password), birth_year))
        user_id = cur.fetchone()['id']
        cur.execute("INSERT INTO wallets (user_id, available_balance) VALUES (%s, %s);", (user_id, balance))
        if float(balance) > 0:
            cur.execute("""
                INSERT INTO wallet_transactions (user_id, tx_type, amount, description)
                VALUES (%s, 'DEPOSIT', %s, 'Başlangıç bakiyesi.');
            """, (user_id, balance))
        return user_id, True

    _, created = ensure_user('admin', 'admin@campus.edu', 'admin', 1995, "0.00", admin_password)
    print('admin account', 'created' if created else "zaten var")

    if demo:
        ids = {}
        for username, email, birth_year, balance in DEMO_USERS:
            ids[username], created = ensure_user(username, email, "student", birth_year, balance, demo_password)
            print(f"Demo User {username}:", 'created' if created else "zaten var")

        cur.execute("SELECT COUNT(*) AS c FROM auctions;")
        if cur.fetchone()["c"] == 0:
            for seller, category, title, desc, sale_type, price, stock, minutes, image in DEMO_AUCTIONS:
                cur.execute("""
                    INSERT INTO auctions (seller_id, category_id, title, description, sale_type, start_price, current_price,
                                          stock_count, end_time)
                    VALUES (%s, (SELECT id FROM categories WHERE name = %s), %s, %s, %s, %s, %s, %s,
                            clock_timestamp()::timestamp + (%s * INTERVAL '1 minute'))
                    RETURNING id;
                """, (ids[seller], category, title, desc, sale_type, price, price, stock, minutes))
                auction_id = cur.fetchone()['id']
                cur.execute("INSERT INTO auction_images (auction_id, image_url) VALUES (%s, %s);", (auction_id, image))
            print(f"{len(DEMO_AUCTIONS)} Demo listing added")
        else:
            print('Listings already exist; no demo listing has been added')

    conn.commit()
    cur.close()
    conn.close()


if __name__ == 'Main':
    main()
