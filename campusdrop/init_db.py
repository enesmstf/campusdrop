"""
Initial seed script: creates the admin account and optional demo users/listings.

Usage (after loading schema.sql):
    ADMIN_PASSWORD='at-least-8-chars' python init_db.py
    ADMIN_PASSWORD='at-least-8-chars' DEMO_PASSWORD='demo1234' python init_db.py --demo

Passwords are never hardcoded in source code or schema.sql; they are read from
environment variables and stored as salted PBKDF2-SHA256 hashes.
"""
import os
import sys

from main import get_db, hash_password

DEMO_USERS = [
    # (username, email, birth_year, initial_balance)
    ("oguzhan", "oguzhan@sivas.edu.tr", 2001, "5000.00"),
    ("enes", "enes@sivas.edu.tr", 2002, "5000.00"),
    ("zeynep_cs", "zeynep@sivas.edu.tr", 2003, "4000.00"),
]

# (seller, category_name, title, description, sale_type, price, stock, duration_min, image_url)
DEMO_AUCTIONS = [
    ("oguzhan", "Lab Equipment", "Rigol Oscilloscope (Lightly Used)",
     "100 MHz, 2-channel digital oscilloscope. Comes with probes and power cable.", "AUCTION", "500.00", 1, 180, "/static/demo/oscilloscope.svg"),
    ("enes", "Development Boards (FPGA/Arduino)", "Basys 3 FPGA Development Board",
     "Used for one semester in the Digital Logic lab. Works without issues.", "AUCTION", "1200.00", 1, 1440, "/static/demo/fpga.svg"),
    ("oguzhan", "Campus Events & Coupons", "Cafeteria 50% Discount Voucher (Flash Drop)",
     "50% discount lunch voucher limited to 5 students. Max 1 per student.", "FLASH_DROP", "50.00", 5, 1440, "/static/demo/coupon.svg"),
    ("zeynep_cs", "Textbooks & Notes", "Database System Concepts Textbook",
     "Clean copy with no missing pages.", "AUCTION", "150.00", 1, 720, "/static/demo/book.svg"),
]


def main():
    admin_password = os.getenv("ADMIN_PASSWORD", "")
    if len(admin_password) < 8:
        sys.exit("The ADMIN_PASSWORD environment variable (at least 8 characters) is required.")
    demo = "--demo" in sys.argv
    demo_password = os.getenv("DEMO_PASSWORD", "")
    if demo and len(demo_password) < 6:
        sys.exit("The DEMO_PASSWORD environment variable (at least 6 characters) is required with --demo.")

    conn = get_db()
    cur = conn.cursor()

    def ensure_user(username, email, role_name, birth_year, balance, password):
        cur.execute("SELECT id FROM users WHERE username = %s;", (username,))
        row = cur.fetchone()
        if row:
            return row["id"], False
        cur.execute("""
            INSERT INTO users (role_id, username, email, password_hash, birth_year)
            VALUES ((SELECT id FROM roles WHERE role_name = %s), %s, %s, %s, %s) RETURNING id;
        """, (role_name, username, email, hash_password(password), birth_year))
        user_id = cur.fetchone()["id"]
        cur.execute("INSERT INTO wallets (user_id, available_balance) VALUES (%s, %s);", (user_id, balance))
        if float(balance) > 0:
            cur.execute("""
                INSERT INTO wallet_transactions (user_id, tx_type, amount, description)
                VALUES (%s, 'DEPOSIT', %s, 'Initial wallet balance.');
            """, (user_id, balance))
        return user_id, True

    _, created = ensure_user("admin", "admin@sivas.edu.tr", "admin", 1995, "0.00", admin_password)
    print("Admin account:", "created" if created else "already exists")

    if demo:
        ids = {}
        for username, email, birth_year, balance in DEMO_USERS:
            ids[username], created = ensure_user(username, email, "student", birth_year, balance, demo_password)
            print(f"Demo user {username}:", "created" if created else "already exists")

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
                auction_id = cur.fetchone()["id"]
                cur.execute("INSERT INTO auction_images (auction_id, image_url) VALUES (%s, %s);", (auction_id, image))
            print(f"{len(DEMO_AUCTIONS)} demo listings added.")
        else:
            print("Listings already exist; skipping demo listings.")

    conn.commit()
    cur.close()
    conn.close()


if __name__ == "__main__":
    main()
