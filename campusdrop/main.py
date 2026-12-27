"""
CampusDrop - Real-Time Campus Auction and Flash Drop Platform
Layers: Presentation (Jinja2 + Tailwind) -> API (FastAPI) -> Queue + Worker -> PostgreSQL (psycopg2)

Design notes:
  * Bid and Flash Drop purchase requests enter an in-memory FIFO queue (/api/bid) without blocking on DB writes.
  * A single background worker thread processes events one by one inside ACID transactions.
  * Row-level locks (SELECT ... FOR UPDATE) enforce consistency at the database layer as a second safeguard.
  * Time checks use PostgreSQL clock_timestamp() so app/DB timezone differences do not cause drift.
Note: Because the queue lives in memory, run uvicorn as a single process (do not pass --workers).
"""
import os
import time
import uuid
import hmac
import queue
import hashlib
import secrets
import threading
from contextlib import asynccontextmanager
from decimal import Decimal, InvalidOperation
from urllib.parse import urlparse

import psycopg2
from psycopg2.errors import UniqueViolation
from psycopg2.extras import RealDictCursor
from fastapi import FastAPI, Request, Form, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.middleware.sessions import SessionMiddleware

# ----------------------------------------------------------------------------
# Configuration (read from environment variables; no secrets hardcoded)
# ----------------------------------------------------------------------------
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
APP_ENV = os.getenv("APP_ENV", "development")
DEV_SECRET = "dev-only-secret-change-me"
SECRET_KEY = os.getenv("SECRET_KEY", DEV_SECRET)
if APP_ENV == "production" and SECRET_KEY == DEV_SECRET:
    raise RuntimeError("The SECRET_KEY environment variable is required when APP_ENV=production.")

PBKDF2_ITERATIONS = int(os.getenv("PBKDF2_ITERATIONS", "200000"))
MAX_DEPOSIT = Decimal("50000")
MAX_AMOUNT = Decimal("10000000")          # below NUMERIC(10,2) upper limit
MAX_QUEUE_SIZE = 5000                     # return 503 if queue is full
RESULT_TTL_SECONDS = 120                  # how long ticket results stay in memory

app_ready_message = None


def get_db():
    """Open a new PostgreSQL connection using DATABASE_URL or DB_* environment variables."""
    database_url = os.getenv("DATABASE_URL")
    if database_url:
        return psycopg2.connect(database_url, cursor_factory=RealDictCursor)
    conn_kwargs = {
        "host": os.getenv("DB_HOST", "localhost"),
        "port": os.getenv("DB_PORT", "5432"),
        "dbname": os.getenv("DB_NAME", "campusdrop"),
        "user": os.getenv("DB_USER", "campususer"),
        "cursor_factory": RealDictCursor,
    }
    db_password = os.getenv("DB_PASSWORD", "")
    if db_password:
        conn_kwargs["password"] = db_password
    return psycopg2.connect(**conn_kwargs)


# ----------------------------------------------------------------------------
# Security helpers: salted PBKDF2 password hashing and money validation
# ----------------------------------------------------------------------------
def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), bytes.fromhex(salt), PBKDF2_ITERATIONS)
    return f"pbkdf2_sha256${PBKDF2_ITERATIONS}${salt}${digest.hex()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        algo, iterations, salt, expected = stored.split("$")
        if algo != "pbkdf2_sha256":
            return False
        digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), bytes.fromhex(salt), int(iterations))
    except (ValueError, TypeError):
        return False
    return hmac.compare_digest(digest.hex(), expected)


def to_money(value) -> Decimal:
    """Validate an incoming monetary amount: finite, rounded to 2 decimals, 0 < amount < 10,000,000."""
    try:
        amount = Decimal(str(value)).quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError, TypeError):
        raise ValueError("Invalid amount.")
    if not amount.is_finite() or amount <= 0 or amount >= MAX_AMOUNT:
        raise ValueError("Amount must be a valid number between 0.01 and 9,999,999.99 TL.")
    return amount


# ----------------------------------------------------------------------------
# FIFO event queue and ticket result cache
# ----------------------------------------------------------------------------
bid_queue = queue.Queue(maxsize=MAX_QUEUE_SIZE)
bid_results = {}


def set_ticket_result(ticket_id, status: str, message: str):
    if ticket_id:
        bid_results[ticket_id] = {"status": status, "message": message, "created_at": time.time()}


def lock_wallets(cur, user_ids, use_locking=True):
    """Always lock wallet rows in ascending user_id order to prevent deadlocks."""
    suffix = "FOR UPDATE" if use_locking else ""
    cur.execute(
        f"SELECT user_id, available_balance, locked_balance FROM wallets "
        f"WHERE user_id = ANY(%s) ORDER BY user_id {suffix};",
        (sorted(set(user_ids)),),
    )
    return {row["user_id"]: row for row in cur.fetchall()}


def process_bid_event(event: dict, use_locking: bool = True):
    """Process one bid or Flash Drop purchase inside an ACID transaction.
    use_locking=False is only used in load_test.py to demonstrate race conditions."""
    ticket_id = event.get("ticket_id")
    try:
        auction_id = int(event["auction_id"])
        user_id = int(event["user_id"])
        bid_amount = to_money(event["bid_amount"])
    except (KeyError, ValueError, TypeError) as exc:
        set_ticket_result(ticket_id, "REJECTED", f"Invalid request: {exc}")
        return

    conn = get_db()
    cur = conn.cursor()
    try:
        lock_clause = "FOR UPDATE" if use_locking else ""
        # Lock listing row and check remaining time against PostgreSQL clock_timestamp()
        cur.execute(f"""
            SELECT seller_id, sale_type, current_price, stock_count, status,
                   (end_time - clock_timestamp()::timestamp) AS time_left
            FROM auctions
            WHERE id = %s {lock_clause};
        """, (auction_id,))
        auction = cur.fetchone()

        if not auction:
            conn.rollback()
            set_ticket_result(ticket_id, "REJECTED", "Listing not found.")
            return
        if auction["seller_id"] == user_id:
            conn.rollback()
            set_ticket_result(ticket_id, "REJECTED", "You cannot bid on your own listing.")
            return

        seconds_left = auction["time_left"].total_seconds()
        if auction["status"] != "ACTIVE" or seconds_left <= 0:
            conn.rollback()
            if auction["sale_type"] == "FLASH_DROP" and auction["stock_count"] <= 0:
                set_ticket_result(ticket_id, "REJECTED", "Sorry, this item is out of stock.")
            else:
                set_ticket_result(ticket_id, "REJECTED", "This listing has expired or closed.")
            return

        # ---------------- MODE A: STANDARD AUCTION ----------------
        if auction["sale_type"] == "AUCTION":
            curr_price = auction["current_price"]
            if bid_amount <= curr_price:
                conn.rollback()
                set_ticket_result(ticket_id, "REJECTED", f"Your bid must be higher than the current price ({curr_price:.2f} TL).")
                return

            cur.execute("""
                SELECT id, user_id, bid_amount FROM bids
                WHERE auction_id = %s AND status = 'ACCEPTED'
                ORDER BY bid_amount DESC LIMIT 1;
            """, (auction_id,))
            prev_bid = cur.fetchone()

            owners = [user_id] + ([prev_bid["user_id"]] if prev_bid else [])
            wallets = lock_wallets(cur, owners, use_locking)
            wallet = wallets.get(user_id)
            if not wallet:
                conn.rollback()
                set_ticket_result(ticket_id, "REJECTED", "User wallet not found.")
                return

            usable = wallet["available_balance"]
            if prev_bid and prev_bid["user_id"] == user_id:
                usable += prev_bid["bid_amount"]          # include leader's own locked funds
            if usable < bid_amount:
                conn.rollback()
                set_ticket_result(ticket_id, "REJECTED", f"Insufficient balance. Available: {usable:.2f} TL.")
                return

            if prev_bid:                                  # refund previous highest bidder (ESCROW_RELEASE)
                prev_amount = prev_bid["bid_amount"]
                cur.execute("UPDATE bids SET status = 'OUTBID' WHERE id = %s;", (prev_bid["id"],))
                cur.execute("""
                    UPDATE wallets
                    SET available_balance = available_balance + %s, locked_balance = locked_balance - %s
                    WHERE user_id = %s;
                """, (prev_amount, prev_amount, prev_bid["user_id"]))
                cur.execute("""
                    INSERT INTO wallet_transactions (user_id, auction_id, tx_type, amount, description)
                    VALUES (%s, %s, 'ESCROW_RELEASE', %s, 'Escrow lock refunded due to a higher bid.');
                """, (prev_bid["user_id"], auction_id, prev_amount))

            cur.execute("""
                UPDATE wallets
                SET available_balance = available_balance - %s, locked_balance = locked_balance + %s
                WHERE user_id = %s;
            """, (bid_amount, bid_amount, user_id))

            ext_note = ""
            if 0 < seconds_left <= 30:                    # Anti-Sniping: extend end_time by +1 min in final 30s
                cur.execute("UPDATE auctions SET end_time = end_time + INTERVAL '1 minute' WHERE id = %s;", (auction_id,))
                ext_note = " (Anti-Sniping: time extended by +1 min)"

            # Trigger trg_after_bid_accepted updates auctions.current_price and inserts ESCROW_LOCK log
            cur.execute("""
                INSERT INTO bids (auction_id, user_id, bid_amount, status)
                VALUES (%s, %s, %s, 'ACCEPTED');
            """, (auction_id, user_id, bid_amount))

            conn.commit()
            set_ticket_result(ticket_id, "ACCEPTED", f"Bid accepted. {bid_amount:.2f} TL locked in escrow.{ext_note}")

        # ---------------- MODE B: FLASH DROP (limit 1 per student) ----------------
        elif auction["sale_type"] == "FLASH_DROP":
            cur.execute("""
                SELECT 1 FROM bids
                WHERE auction_id = %s AND user_id = %s AND status = 'WINNER';
            """, (auction_id, user_id))
            if cur.fetchone():
                conn.rollback()
                set_ticket_result(ticket_id, "REJECTED", "You already bought 1 item from this Flash Drop (limit: 1 per student).")
                return
            if auction["stock_count"] <= 0:
                conn.rollback()
                set_ticket_result(ticket_id, "REJECTED", "Sorry, this item is out of stock.")
                return

            price = auction["current_price"]              # fixed price; ignore client-supplied amount
            wallets = lock_wallets(cur, [user_id, auction["seller_id"]], use_locking)
            wallet = wallets.get(user_id)
            if not wallet:
                conn.rollback()
                set_ticket_result(ticket_id, "REJECTED", "User wallet not found.")
                return
            if wallet["available_balance"] < price:
                conn.rollback()
                set_ticket_result(ticket_id, "REJECTED", f"Insufficient balance. Required: {price:.2f} TL.")
                return

            cur.execute("UPDATE wallets SET available_balance = available_balance - %s WHERE user_id = %s;", (price, user_id))
            cur.execute("UPDATE wallets SET available_balance = available_balance + %s WHERE user_id = %s;", (price, auction["seller_id"]))
            cur.execute("""
                UPDATE auctions
                SET stock_count = stock_count - 1,
                    status = CASE WHEN stock_count - 1 = 0 THEN 'COMPLETED' ELSE status END
                WHERE id = %s;
            """, (auction_id,))
            cur.execute("""
                INSERT INTO bids (auction_id, user_id, bid_amount, status) VALUES (%s, %s, %s, 'WINNER');
            """, (auction_id, user_id, price))
            cur.execute("""
                INSERT INTO orders (auction_id, buyer_id, seller_id, final_price) VALUES (%s, %s, %s, %s);
            """, (auction_id, user_id, auction["seller_id"], price))
            cur.execute("""
                INSERT INTO wallet_transactions (user_id, auction_id, tx_type, amount, description)
                VALUES (%s, %s, 'FLASH_PURCHASE', %s, 'Flash Drop item purchased directly.');
            """, (user_id, auction_id, price))
            cur.execute("""
                INSERT INTO wallet_transactions (user_id, auction_id, tx_type, amount, description)
                VALUES (%s, %s, 'SALE_INCOME', %s, 'Flash Drop sale income.');
            """, (auction["seller_id"], auction_id, price))

            conn.commit()
            set_ticket_result(ticket_id, "ACCEPTED", f"Purchase complete. You bought this Flash Drop item for {price:.2f} TL.")

    except Exception as exc:
        conn.rollback()
        print(f"[WORKER] Transaction rolled back: {type(exc).__name__}: {exc}")
        set_ticket_result(ticket_id, "REJECTED", f"Transaction rolled back: {type(exc).__name__}")
    finally:
        cur.close()
        conn.close()


def purge_old_results():
    cutoff = time.time() - RESULT_TTL_SECONDS
    for key in [k for k, v in list(bid_results.items()) if v["created_at"] < cutoff]:
        bid_results.pop(key, None)


def queue_worker_loop():
    """Single worker thread processing queued events in strict FIFO order."""
    last_purge = time.time()
    while True:
        try:
            event = bid_queue.get(timeout=2)
            try:
                process_bid_event(event, use_locking=True)
            finally:
                bid_queue.task_done()
        except queue.Empty:
            pass
        except Exception as exc:
            print(f"[WORKER ERROR] {exc}")
        if time.time() - last_purge > 30:
            purge_old_results()
            last_purge = time.time()


@asynccontextmanager
async def lifespan(app: FastAPI):
    threading.Thread(target=queue_worker_loop, daemon=True, name="bid-worker").start()
    yield


app = FastAPI(title="CampusDrop — Real-Time Campus Auction Platform", lifespan=lifespan)
app.add_middleware(
    SessionMiddleware,
    secret_key=SECRET_KEY,
    same_site="lax",
    https_only=(APP_ENV == "production"),
    max_age=14 * 24 * 3600,
)
app.mount("/static", StaticFiles(directory=os.path.join(BASE_DIR, "static")), name="static")
templates = Jinja2Templates(directory=os.path.join(BASE_DIR, "templates"))


# ----------------------------------------------------------------------------
# Helper queries: current user, settlement, and cancellation
# ----------------------------------------------------------------------------
def get_current_user(request: Request, conn):
    user_id = request.session.get("user_id")
    if not user_id:
        return None
    cur = conn.cursor()
    cur.execute("SELECT * FROM vw_user_profiles WHERE id = %s;", (user_id,))   # view computes derived age
    user = cur.fetchone()
    cur.close()
    return user


def safe_back(request: Request) -> str:
    """Keep only path + query from Referer header to prevent open redirects."""
    ref = urlparse(request.headers.get("referer", "/"))
    return (ref.path or "/") + (f"?{ref.query}" if ref.query else "")


def settle_auction(conn, auction_id: int):
    """Settle one expired listing inside its own transaction. Locks the row and re-checks status
    so concurrent requests can never settle the same listing twice."""
    cur = conn.cursor()
    cur.execute("""
        SELECT id, seller_id, sale_type, status,
               (end_time <= clock_timestamp()::timestamp) AS expired
        FROM auctions WHERE id = %s FOR UPDATE;
    """, (auction_id,))
    auction = cur.fetchone()
    if not auction or auction["status"] != "ACTIVE" or not auction["expired"]:
        conn.rollback()                      # already closed or extended by anti-sniping
        cur.close()
        return

    if auction["sale_type"] == "AUCTION":
        cur.execute("""
            SELECT id, user_id, bid_amount FROM bids
            WHERE auction_id = %s AND status = 'ACCEPTED'
            ORDER BY bid_amount DESC LIMIT 1;
        """, (auction_id,))
        win_bid = cur.fetchone()
        if win_bid:
            amount, winner_id, seller_id = win_bid["bid_amount"], win_bid["user_id"], auction["seller_id"]
            lock_wallets(cur, [winner_id, seller_id])
            cur.execute("UPDATE bids SET status = 'WINNER' WHERE id = %s;", (win_bid["id"],))
            cur.execute("UPDATE wallets SET locked_balance = locked_balance - %s WHERE user_id = %s;", (amount, winner_id))
            cur.execute("UPDATE wallets SET available_balance = available_balance + %s WHERE user_id = %s;", (amount, seller_id))
            cur.execute("""
                INSERT INTO orders (auction_id, buyer_id, seller_id, final_price)
                VALUES (%s, %s, %s, %s) ON CONFLICT (auction_id, buyer_id) DO NOTHING;
            """, (auction_id, winner_id, seller_id, amount))
            cur.execute("""
                INSERT INTO wallet_transactions (user_id, auction_id, tx_type, amount, description)
                VALUES (%s, %s, 'SETTLEMENT', %s, 'Auction won - escrow settled to order.');
            """, (winner_id, auction_id, amount))
            cur.execute("""
                INSERT INTO wallet_transactions (user_id, auction_id, tx_type, amount, description)
                VALUES (%s, %s, 'SALE_INCOME', %s, 'Auction sale income.');
            """, (seller_id, auction_id, amount))
    cur.execute("UPDATE auctions SET status = 'COMPLETED' WHERE id = %s;", (auction_id,))
    conn.commit()
    cur.close()


def finalize_expired_auctions(conn):
    """Settle all expired listings (auctions pay seller + create order; Flash Drops close)."""
    cur = conn.cursor()
    cur.execute("""
        SELECT id FROM auctions
        WHERE status = 'ACTIVE' AND end_time <= clock_timestamp()::timestamp
        ORDER BY id;
    """)
    expired_ids = [row["id"] for row in cur.fetchall()]
    conn.commit()
    cur.close()
    for auction_id in expired_ids:
        try:
            settle_auction(conn, auction_id)
        except Exception as exc:
            conn.rollback()
            print(f"[SETTLE] Listing {auction_id} could not be settled: {type(exc).__name__}: {exc}")


def cancel_auction(conn, auction_id: int) -> str:
    """Admin cancel: marks an active listing CANCELLED and refunds the leader's escrow lock."""
    cur = conn.cursor()
    cur.execute("SELECT status, sale_type FROM auctions WHERE id = %s FOR UPDATE;", (auction_id,))
    auction = cur.fetchone()
    if not auction:
        conn.rollback()
        cur.close()
        return "NOT_FOUND"
    if auction["status"] != "ACTIVE":
        conn.rollback()
        cur.close()
        return "NOT_ACTIVE"
    if auction["sale_type"] == "AUCTION":
        cur.execute("""
            SELECT id, user_id, bid_amount FROM bids
            WHERE auction_id = %s AND status = 'ACCEPTED'
            ORDER BY bid_amount DESC LIMIT 1;
        """, (auction_id,))
        leader = cur.fetchone()
        if leader:
            lock_wallets(cur, [leader["user_id"]])
            cur.execute("""
                UPDATE wallets
                SET available_balance = available_balance + %s, locked_balance = locked_balance - %s
                WHERE user_id = %s;
            """, (leader["bid_amount"], leader["bid_amount"], leader["user_id"]))
            cur.execute("UPDATE bids SET status = 'REJECTED' WHERE id = %s;", (leader["id"],))
            cur.execute("""
                INSERT INTO wallet_transactions (user_id, auction_id, tx_type, amount, description)
                VALUES (%s, %s, 'ESCROW_RELEASE', %s, 'Listing cancelled by admin - escrow lock refunded.');
            """, (leader["user_id"], auction_id, leader["bid_amount"]))
    cur.execute("UPDATE auctions SET status = 'CANCELLED' WHERE id = %s;", (auction_id,))
    conn.commit()
    cur.close()
    return "CANCELLED"


# ----------------------------------------------------------------------------
# Authentication routes
# ----------------------------------------------------------------------------
@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    return templates.TemplateResponse(request=request, name="login.html", context={"error": None})


@app.post("/login")
def login_submit(request: Request, username: str = Form(...), password: str = Form(...)):
    conn = get_db()
    cur = conn.cursor()
    cur.execute("SELECT id, password_hash FROM users WHERE username = %s;", (username.strip(),))
    user = cur.fetchone()
    cur.close()
    conn.close()

    if not user or not verify_password(password, user["password_hash"]):
        return templates.TemplateResponse(request=request, name="login.html", context={
            "error": "Wrong username or password."
        })
    request.session["user_id"] = user["id"]
    return RedirectResponse(url="/", status_code=303)


@app.get("/register", response_class=HTMLResponse)
async def register_page(request: Request):
    return templates.TemplateResponse(request=request, name="register.html", context={"error": None})


@app.post("/register")
def register_submit(
    request: Request,
    username: str = Form(...),
    email: str = Form(...),
    password: str = Form(...),
    birth_year: int = Form(2003),
):
    username, email = username.strip(), email.strip()
    error = None
    if not (3 <= len(username) <= 30) or not username.replace("_", "").isalnum():
        error = "Username must be 3 to 30 characters and use only letters, numbers, and underscores."
    elif "@" not in email or len(email) > 100:
        error = "Please enter a valid email address."
    elif len(password) < 6:
        error = "Password must be at least 6 characters."
    elif not (1940 <= birth_year <= 2015):
        error = "Birth year must be between 1940 and 2015."
    if error:
        return templates.TemplateResponse(request=request, name="register.html", context={"error": error}, status_code=400)

    conn = get_db()
    cur = conn.cursor()
    try:
        cur.execute("""
            INSERT INTO users (role_id, username, email, password_hash, birth_year)
            VALUES (1, %s, %s, %s, %s) RETURNING id;
        """, (username, email, hash_password(password), birth_year))
        new_id = cur.fetchone()["id"]
        cur.execute("INSERT INTO wallets (user_id, available_balance, locked_balance) VALUES (%s, 2500.00, 0.00);", (new_id,))
        cur.execute("""
            INSERT INTO wallet_transactions (user_id, tx_type, amount, description)
            VALUES (%s, 'DEPOSIT', 2500.00, 'Welcome virtual wallet balance.');
        """, (new_id,))
        conn.commit()
        request.session["user_id"] = new_id
        return RedirectResponse(url="/", status_code=303)
    except UniqueViolation:
        conn.rollback()
        return templates.TemplateResponse(request=request, name="register.html", context={
            "error": "Username or email is already registered."
        }, status_code=400)
    except psycopg2.Error:
        conn.rollback()
        return templates.TemplateResponse(request=request, name="register.html", context={
            "error": "Account could not be created due to a database constraint."
        }, status_code=400)
    finally:
        cur.close()
        conn.close()


@app.get("/logout")
async def logout(request: Request):
    request.session.clear()
    return RedirectResponse(url="/login", status_code=303)


# ----------------------------------------------------------------------------
# Home page, category filter, and watchlist (M:N)
# ----------------------------------------------------------------------------
END_AT_SQL = "a.end_time AT TIME ZONE current_setting('TimeZone') AS end_at"


@app.get("/", response_class=HTMLResponse)
def home(request: Request, category_id: int = None, only_watchlist: bool = False):
    conn = get_db()
    finalize_expired_auctions(conn)
    current_user = get_current_user(request, conn)
    cur = conn.cursor()

    cur.execute("SELECT * FROM categories ORDER BY id;")
    categories = cur.fetchall()

    watched_ids = set()
    if current_user:
        cur.execute("SELECT auction_id FROM watchlists WHERE user_id = %s;", (current_user["id"],))
        watched_ids = {r["auction_id"] for r in cur.fetchall()}

    query = f"""
        SELECT a.*, {END_AT_SQL}, u.username AS seller_name, c.name AS category_name,
               (SELECT image_url FROM auction_images WHERE auction_id = a.id ORDER BY id LIMIT 1) AS cover_image
        FROM auctions a
        JOIN users u ON a.seller_id = u.id
        JOIN categories c ON a.category_id = c.id
        WHERE a.status = 'ACTIVE'
    """
    params = []
    if category_id:
        query += " AND a.category_id = %s"
        params.append(category_id)
    if only_watchlist and current_user:
        query += " AND a.id IN (SELECT auction_id FROM watchlists WHERE user_id = %s)"
        params.append(current_user["id"])
    query += " ORDER BY a.id DESC;"

    cur.execute(query, tuple(params))
    auctions = cur.fetchall()
    cur.close()
    conn.close()
    return templates.TemplateResponse(request=request, name="index.html", context={
        "current_user": current_user,
        "auctions": auctions,
        "categories": categories,
        "selected_category": category_id,
        "only_watchlist": only_watchlist,
        "watched_ids": watched_ids,
    })


@app.post("/watchlist/toggle/{auction_id}")
def toggle_watchlist(request: Request, auction_id: int):
    user_id = request.session.get("user_id")
    if not user_id:
        return RedirectResponse(url="/login", status_code=303)
    conn = get_db()
    cur = conn.cursor()
    try:
        cur.execute("DELETE FROM watchlists WHERE user_id = %s AND auction_id = %s RETURNING 1;", (user_id, auction_id))
        if not cur.fetchone():
            cur.execute("INSERT INTO watchlists (user_id, auction_id) VALUES (%s, %s);", (user_id, auction_id))
        conn.commit()
    except psycopg2.Error:
        conn.rollback()
    finally:
        cur.close()
        conn.close()
    return RedirectResponse(url=safe_back(request), status_code=303)


# ----------------------------------------------------------------------------
# Wallet page and deposits
# ----------------------------------------------------------------------------
@app.get("/wallet", response_class=HTMLResponse)
def wallet_page(request: Request, success: str = None, error: str = None):
    conn = get_db()
    current_user = get_current_user(request, conn)
    if not current_user:
        conn.close()
        return RedirectResponse(url="/login", status_code=303)
    cur = conn.cursor()
    cur.execute("""
        SELECT * FROM wallet_transactions WHERE user_id = %s ORDER BY created_at DESC, id DESC LIMIT 25;
    """, (current_user["id"],))
    transactions = cur.fetchall()
    cur.close()
    conn.close()
    return templates.TemplateResponse(request=request, name="wallet.html", context={
        "current_user": current_user,
        "transactions": transactions,
        "success": success,
        "error": error,
    })


@app.post("/wallet/deposit")
def wallet_deposit(request: Request, amount: str = Form(...)):
    user_id = request.session.get("user_id")
    if not user_id:
        return RedirectResponse(url="/login", status_code=303)
    try:
        value = to_money(amount)
        if value > MAX_DEPOSIT:
            raise ValueError
    except ValueError:
        return RedirectResponse(url="/wallet?error=You+can+deposit+between+1+TL+and+50,000+TL+at+a+time.", status_code=303)

    conn = get_db()
    cur = conn.cursor()
    cur.execute("UPDATE wallets SET available_balance = available_balance + %s WHERE user_id = %s;", (value, user_id))
    cur.execute("""
        INSERT INTO wallet_transactions (user_id, tx_type, amount, description)
        VALUES (%s, 'DEPOSIT', %s, 'Virtual wallet balance topped up by user.');
    """, (user_id, value))
    conn.commit()
    cur.close()
    conn.close()
    return RedirectResponse(url=f"/wallet?success={value:.2f}+TL+added+to+your+wallet.", status_code=303)


# ----------------------------------------------------------------------------
# Listing detail, FIFO bid API, and live status polling
# ----------------------------------------------------------------------------
@app.get("/auction/{auction_id}", response_class=HTMLResponse)
def auction_detail(request: Request, auction_id: int):
    conn = get_db()
    finalize_expired_auctions(conn)
    current_user = get_current_user(request, conn)
    cur = conn.cursor()

    cur.execute(f"""
        SELECT a.*, {END_AT_SQL}, u.username AS seller_name, c.name AS category_name
        FROM auctions a
        JOIN users u ON a.seller_id = u.id
        JOIN categories c ON a.category_id = c.id
        WHERE a.id = %s;
    """, (auction_id,))
    auction = cur.fetchone()
    if not auction:
        cur.close()
        conn.close()
        raise HTTPException(status_code=404, detail="Listing not found.")

    cur.execute("SELECT image_url FROM auction_images WHERE auction_id = %s ORDER BY id;", (auction_id,))
    images = [r["image_url"] for r in cur.fetchall()]

    cur.execute("""
        SELECT b.*, u.username FROM bids b
        JOIN users u ON b.user_id = u.id
        WHERE b.auction_id = %s
        ORDER BY b.created_at DESC, b.id DESC LIMIT 10;
    """, (auction_id,))
    bids = cur.fetchall()

    is_watched = False
    if current_user:
        cur.execute("SELECT 1 FROM watchlists WHERE user_id = %s AND auction_id = %s;", (current_user["id"], auction_id))
        is_watched = bool(cur.fetchone())
    cur.close()
    conn.close()
    return templates.TemplateResponse(request=request, name="auction.html", context={
        "current_user": current_user,
        "auction": auction,
        "images": images,
        "bids": bids,
        "is_watched": is_watched,
    })


@app.post("/api/bid")
async def place_bid(request: Request, auction_id: int = Form(...), bid_amount: str = Form(...)):
    """Fast non-blocking endpoint: validates input, issues a ticket, and pushes to FIFO queue."""
    user_id = request.session.get("user_id")
    if not user_id:
        return JSONResponse({"status": "ERROR", "message": "You must be signed in to place a bid."}, status_code=401)
    try:
        amount = to_money(bid_amount)
    except ValueError as exc:
        return JSONResponse({"status": "ERROR", "message": str(exc)}, status_code=400)

    ticket_id = str(uuid.uuid4())
    event = {"ticket_id": ticket_id, "auction_id": auction_id, "user_id": user_id, "bid_amount": str(amount)}
    try:
        bid_queue.put_nowait(event)
    except queue.Full:
        return JSONResponse({"status": "ERROR", "message": "The queue is full right now. Please try again."}, status_code=503)
    return JSONResponse({
        "status": "QUEUED",
        "ticket_id": ticket_id,
        "message": f"Request queued in FIFO order (position: {bid_queue.qsize()}). Processing...",
    })


@app.get("/api/bid-result/{ticket_id}")
async def get_bid_result(ticket_id: str):
    res = bid_results.get(ticket_id)
    if not res:
        return JSONResponse({"status": "PENDING"})
    return JSONResponse(res)


@app.get("/api/status/{auction_id}")
def get_auction_status(auction_id: int):
    conn = get_db()
    finalize_expired_auctions(conn)
    cur = conn.cursor()
    cur.execute(f"""
        SELECT a.current_price, a.stock_count, a.status, {END_AT_SQL},
               EXTRACT(EPOCH FROM (a.end_time - clock_timestamp()::timestamp)) AS seconds_left
        FROM auctions a WHERE a.id = %s;
    """, (auction_id,))
    auction = cur.fetchone()
    cur.close()
    conn.close()
    if not auction:
        return JSONResponse({"status": "NOT_FOUND"}, status_code=404)
    return {
        "current_price": float(auction["current_price"]),
        "stock_count": auction["stock_count"],
        "end_at": auction["end_at"].isoformat(),
        "seconds_left": float(auction["seconds_left"]),
        "status": auction["status"],
    }


# ----------------------------------------------------------------------------
# Create new listing
# ----------------------------------------------------------------------------
def render_create_with_error(request: Request, conn, current_user, message: str):
    cur = conn.cursor()
    cur.execute("SELECT * FROM categories ORDER BY id;")
    categories = cur.fetchall()
    cur.close()
    return templates.TemplateResponse(request=request, name="create.html", context={
        "current_user": current_user,
        "categories": categories,
        "error": message,
    }, status_code=400)


@app.get("/create", response_class=HTMLResponse)
def create_page(request: Request):
    conn = get_db()
    current_user = get_current_user(request, conn)
    if not current_user:
        conn.close()
        return RedirectResponse(url="/login", status_code=303)
    cur = conn.cursor()
    cur.execute("SELECT * FROM categories ORDER BY id;")
    categories = cur.fetchall()
    cur.close()
    conn.close()
    return templates.TemplateResponse(request=request, name="create.html", context={
        "current_user": current_user,
        "categories": categories,
        "error": None,
    })


@app.post("/create")
def create_auction(
    request: Request,
    category_id: int = Form(...),
    title: str = Form(...),
    description: str = Form(...),
    image_urls: str = Form(""),
    sale_type: str = Form(...),
    start_price: str = Form(...),
    stock_count: int = Form(1),
    duration_minutes: int = Form(...),
):
    conn = get_db()
    current_user = get_current_user(request, conn)
    if not current_user:
        conn.close()
        return RedirectResponse(url="/login", status_code=303)
    user_id = current_user["id"]

    try:
        price = to_money(start_price)
    except ValueError as exc:
        resp = render_create_with_error(request, conn, current_user, str(exc))
        conn.close()
        return resp
    if sale_type not in ("AUCTION", "FLASH_DROP"):
        resp = render_create_with_error(request, conn, current_user, "Invalid sale type.")
        conn.close()
        return resp
    if not (1 <= duration_minutes <= 10080):
        resp = render_create_with_error(request, conn, current_user, "Duration must be between 1 minute and 7 days.")
        conn.close()
        return resp
    final_stock = 1 if sale_type == "AUCTION" else stock_count
    if not (1 <= final_stock <= 1000):
        resp = render_create_with_error(request, conn, current_user, "Stock count must be between 1 and 1000.")
        conn.close()
        return resp
    title, description = title.strip()[:150], description.strip()
    if not title:
        resp = render_create_with_error(request, conn, current_user, "Title cannot be empty.")
        conn.close()
        return resp

    urls = [u.strip() for u in image_urls.splitlines() if u.strip()]
    if any(not u.lower().startswith(("http://", "https://", "/static/")) for u in urls):
        resp = render_create_with_error(request, conn, current_user, "Image URLs must start with http://, https://, or /static/.")
        conn.close()
        return resp
    if not urls:
        urls = ["/static/demo/default.svg"]

    cur = conn.cursor()
    try:
        cur.execute("""
            INSERT INTO auctions (seller_id, category_id, title, description, sale_type, start_price, current_price, stock_count, end_time)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, clock_timestamp()::timestamp + (%s * INTERVAL '1 minute'))
            RETURNING id;
        """, (user_id, category_id, title, description, sale_type, price, price, final_stock, duration_minutes))
        new_auction_id = cur.fetchone()["id"]
        for url in urls:
            cur.execute("INSERT INTO auction_images (auction_id, image_url) VALUES (%s, %s);", (new_auction_id, url))
        conn.commit()
    except psycopg2.errors.ForeignKeyViolation:
        conn.rollback()
        cur.close()
        resp = render_create_with_error(request, conn, current_user, "Selected category does not exist.")
        conn.close()
        return resp
    except psycopg2.Error:
        conn.rollback()
        cur.close()
        resp = render_create_with_error(request, conn, current_user, "Listing could not be saved due to a database constraint.")
        conn.close()
        return resp
    cur.close()
    conn.close()
    return RedirectResponse(url=f"/auction/{new_auction_id}", status_code=303)


# ----------------------------------------------------------------------------
# Winners and wallet audit log page
# ----------------------------------------------------------------------------
@app.get("/winners", response_class=HTMLResponse)
def winners_page(request: Request):
    conn = get_db()
    finalize_expired_auctions(conn)
    current_user = get_current_user(request, conn)
    cur = conn.cursor()
    cur.execute("SELECT * FROM vw_weekly_winners ORDER BY won_at DESC, order_id DESC LIMIT 100;")
    winners = cur.fetchall()
    cur.execute("""
        SELECT wt.*, u.username FROM wallet_transactions wt
        JOIN users u ON wt.user_id = u.id
        ORDER BY wt.created_at DESC, wt.id DESC LIMIT 20;
    """)
    logs = cur.fetchall()
    cur.close()
    conn.close()
    return templates.TemplateResponse(request=request, name="winners.html", context={
        "current_user": current_user,
        "winners": winners,
        "logs": logs,
    })


# ----------------------------------------------------------------------------
# Admin panel (role-based access control)
# ----------------------------------------------------------------------------
def current_admin(request: Request, conn):
    user = get_current_user(request, conn)
    return user if user and user["role_name"] == "admin" else None


@app.get("/admin", response_class=HTMLResponse)
def admin_panel(request: Request):
    conn = get_db()
    current_user = current_admin(request, conn)
    if not current_user:
        conn.close()
        return RedirectResponse(url="/", status_code=303)
    cur = conn.cursor()
    cur.execute("SELECT * FROM vw_user_profiles ORDER BY id;")
    users = cur.fetchall()
    cur.execute("""
        SELECT a.*, u.username AS seller_name, c.name AS category_name
        FROM auctions a
        JOIN users u ON a.seller_id = u.id
        JOIN categories c ON a.category_id = c.id
        ORDER BY a.id DESC;
    """)
    auctions = cur.fetchall()
    cur.close()
    conn.close()
    return templates.TemplateResponse(request=request, name="admin.html", context={
        "current_user": current_user,
        "users": users,
        "auctions": auctions,
    })


@app.post("/admin/add-balance")
def admin_add_balance(request: Request, target_user_id: int = Form(...), amount: str = Form(...)):
    conn = get_db()
    if current_admin(request, conn):
        try:
            value = to_money(amount)
        except ValueError:
            conn.close()
            return RedirectResponse(url="/admin", status_code=303)
        cur = conn.cursor()
        cur.execute("UPDATE wallets SET available_balance = available_balance + %s WHERE user_id = %s RETURNING 1;", (value, target_user_id))
        if cur.fetchone():
            cur.execute("""
                INSERT INTO wallet_transactions (user_id, tx_type, amount, description)
                VALUES (%s, 'DEPOSIT', %s, 'Balance topped up by admin.');
            """, (target_user_id, value))
        conn.commit()
        cur.close()
    conn.close()
    return RedirectResponse(url="/admin", status_code=303)


@app.post("/admin/cancel-auction")
def admin_cancel_auction(request: Request, auction_id: int = Form(...)):
    conn = get_db()
    if current_admin(request, conn):
        cancel_auction(conn, auction_id)
    conn.close()
    return RedirectResponse(url="/admin", status_code=303)
