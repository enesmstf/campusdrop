"""
Database-layer concurrency test: 80 concurrent threads bid on the same listing.
Bypasses the FIFO queue and calls process_bid_event directly to isolate the effect of
SELECT ... FOR UPDATE row locking (race condition when disabled, consistent when enabled).

Usage (only runs against a *_test database): python load_test.py
"""
import os
import sys
import time
import uuid
import threading

os.environ.pop("DATABASE_URL", None)
os.environ["DB_NAME"] = os.getenv("TEST_DB_NAME", "campusdrop_test")
assert os.environ["DB_NAME"].endswith("_test"), "Safety check: load test only runs on a '_test' database."
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import main  # noqa: E402

THREADS = 80


def q(sql, args=None):
    conn = main.get_db()
    cur = conn.cursor()
    cur.execute(sql, args)
    rows = cur.fetchall() if cur.description else None
    conn.commit()
    cur.close()
    conn.close()
    return rows


def new_user(balance):
    name = "lt_" + uuid.uuid4().hex[:10]
    uid = q("INSERT INTO users (role_id, username, email, password_hash) VALUES (1, %s, %s, 'x') RETURNING user_id;",
            (name, name + "@test.local"))[0]["user_id"]
    q("INSERT INTO wallets (user_id, available_balance) VALUES (%s, %s);", (uid, balance))
    return uid


def run(use_locking: bool):
    seller, user_a, user_b = new_user(0), new_user(5000), new_user(5000)
    auction_id = q("""
        INSERT INTO auctions (seller_id, category_id, title, description, sale_type, start_price, current_price, stock_count, end_time)
        VALUES (%s, 1, 'Load test listing', 'test', 'AUCTION', 100, 100, 1, clock_timestamp()::timestamp + INTERVAL '1 hour')
        RETURNING auction_id;
    """, (seller,))[0]["auction_id"]
    total_before = q("SELECT SUM(available_balance + locked_balance) t FROM wallets WHERE user_id = ANY(%s);", ([user_a, user_b],))[0]["t"]

    barrier = threading.Barrier(THREADS)

    def worker(i):
        barrier.wait()
        main.process_bid_event({
            "ticket_id": str(uuid.uuid4()), "auction_id": auction_id,
            "user_id": user_a if i % 2 == 0 else user_b, "bid_amount": 110 + 5 * i,
        }, use_locking=use_locking)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(THREADS)]
    start = time.perf_counter()
    [t.start() for t in threads]
    [t.join() for t in threads]
    elapsed = time.perf_counter() - start

    accepted = q("SELECT COUNT(*) c FROM bids WHERE auction_id = %s AND status = 'ACCEPTED';", (auction_id,))[0]["c"]
    price = q("SELECT current_price p FROM auctions WHERE auction_id = %s;", (auction_id,))[0]["p"]
    locked = q("SELECT SUM(locked_balance) l FROM wallets WHERE user_id = ANY(%s);", ([user_a, user_b],))[0]["l"]
    total_after = q("SELECT SUM(available_balance + locked_balance) t FROM wallets WHERE user_id = ANY(%s);", ([user_a, user_b],))[0]["t"]

    label = "ROW LOCKING ON (SELECT FOR UPDATE)" if use_locking else "ROW LOCKING OFF (no lock)"
    print(f"--- {label} ({THREADS} concurrent requests) ---")
    print(f"Elapsed: {elapsed:.2f} s")
    print(f"Active accepted bids (expected: 1): {accepted}")
    print(f"Current price: {price} TL | Total locked: {locked} TL (must match)")
    print(f"Total balance (expected: {total_before} TL): {total_after} TL")
    ok = accepted == 1 and locked == price and total_after == total_before
    print("RESULT:", "DATA CONSISTENCY PRESERVED" if ok else "RACE CONDITION DETECTED")
    print()
    return ok


def ensure_lookup_rows():
    q("INSERT INTO roles (role_name) VALUES ('student'), ('seller'), ('admin') ON CONFLICT (role_name) DO NOTHING;")
    q("INSERT INTO categories (name) VALUES ('Textbooks & Notes') ON CONFLICT (name) DO NOTHING;")


if __name__ == "__main__":
    print(f"Database: {os.environ['DB_NAME']}\n")
    ensure_lookup_rows()
    unlocked_ok = run(use_locking=False)
    locked_ok = run(use_locking=True)
    sys.exit(0 if (locked_ok and not unlocked_ok) else 1)
