"""Shared pytest fixtures: tests never run on the live DB, only on a *_test database."""
import os
import sys
import uuid
import pathlib
from decimal import Decimal

import pytest

os.environ.pop("DATABASE_URL", None)
os.environ["DB_NAME"] = os.getenv("TEST_DB_NAME", "campusdrop_test")
assert os.environ["DB_NAME"].endswith("_test"), "Safety check: tests only run on a database ending with '_test'."
os.environ.setdefault("PBKDF2_ITERATIONS", "1000")          # fast hashing during tests

ROOT = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
import main  # noqa: E402  (import after setting DB_NAME)


@pytest.fixture(scope="session", autouse=True)
def fresh_schema():
    """Reset the test database, rebuild schema.sql, and insert lookup rows."""
    conn = main.get_db()
    cur = conn.cursor()
    cur.execute((ROOT / "drop_all.sql").read_text(encoding="utf-8"))
    cur.execute((ROOT / "schema.sql").read_text(encoding="utf-8"))
    cur.execute("""
        INSERT INTO roles (role_name) VALUES ('student'), ('seller'), ('admin');
        INSERT INTO categories (name) VALUES
            ('Textbooks & Notes'),
            ('Development Boards (FPGA/Arduino)'),
            ('Lab Equipment'),
            ('Electronics & Computers'),
            ('Campus Events & Coupons');
    """)
    conn.commit()
    cur.close()
    conn.close()


class Helper:
    """Small DB helpers so each test creates its own isolated users and listings."""

    def q(self, sql, args=None):
        conn = main.get_db()
        cur = conn.cursor()
        cur.execute(sql, args)
        rows = cur.fetchall() if cur.description else None
        conn.commit()
        cur.close()
        conn.close()
        return rows

    def user(self, balance=1000, birth_year=2003):
        name = "t_" + uuid.uuid4().hex[:10]
        uid = self.q("""
            INSERT INTO users (role_id, username, email, password_hash, birth_year)
            VALUES (1, %s, %s, 'x', %s) RETURNING user_id;
        """, (name, name + "@test.local", birth_year))[0]["user_id"]
        self.q("INSERT INTO wallets (user_id, available_balance) VALUES (%s, %s);", (uid, balance))
        return uid

    def auction(self, seller_id, sale_type="AUCTION", price=100, stock=1, seconds=3600):
        return self.q("""
            INSERT INTO auctions (seller_id, category_id, title, description, sale_type, start_price, current_price,
                                  stock_count, end_time)
            VALUES (%s, 1, %s, 'test', %s, %s, %s, %s, clock_timestamp()::timestamp + (%s * INTERVAL '1 second'))
            RETURNING auction_id;
        """, (seller_id, "Test listing " + uuid.uuid4().hex[:6], sale_type, price, price, stock, seconds))[0]["auction_id"]

    def expire(self, auction_id):
        self.q("UPDATE auctions SET end_time = clock_timestamp()::timestamp - INTERVAL '1 second' WHERE auction_id = %s;", (auction_id,))

    def wallet(self, user_id):
        w = self.q("SELECT available_balance AS a, locked_balance AS l FROM wallets WHERE user_id = %s;", (user_id,))[0]
        return w["a"], w["l"]

    def money(self, user_ids):
        return self.q("SELECT SUM(available_balance + locked_balance) AS t FROM wallets WHERE user_id = ANY(%s);", (list(user_ids),))[0]["t"]

    def bid(self, auction_id, user_id, amount):
        ticket = str(uuid.uuid4())
        main.process_bid_event({"ticket_id": ticket, "auction_id": auction_id, "user_id": user_id, "bid_amount": amount})
        return main.bid_results[ticket]


@pytest.fixture
def h():
    return Helper()


D = Decimal
