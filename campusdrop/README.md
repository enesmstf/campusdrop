# CampusDrop

Real-time student-to-student campus auction and Flash Drop (limited stock) platform.
Built with FastAPI, PostgreSQL (`psycopg2`), and Jinja2 templates styled with locally compiled Tailwind CSS.

## 1. Database Setup
```bash
sudo -u postgres psql -c "CREATE USER campususer WITH PASSWORD 'change-me';"
sudo -u postgres createdb -O campususer campusdrop
sudo -u postgres createdb -O campususer campusdrop_test   # for pytest and load tests
psql -h localhost -U campususer -d campusdrop -f schema.sql
```
> Do not re-run `drop_all.sql` or `schema.sql` against a live production database.

## 2. Application Setup
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env     # fill in your database credentials and SECRET_KEY
set -a; source .env; set +a
ADMIN_PASSWORD='at-least-8-chars' python init_db.py
ADMIN_PASSWORD='at-least-8-chars' DEMO_PASSWORD='demo1234' python init_db.py --demo
uvicorn main:app --host 127.0.0.1 --port 8000   # single worker
```

Open `http://127.0.0.1:8000` in your browser.

## 3. Running Tests
```bash
pytest -v                      # unit and concurrency tests on campusdrop_test
python load_test.py            # DB-level row locking test (80 concurrent threads)
python http_load_test.py --base http://127.0.0.1:8000 --users 500 --stock 10
# Tip: start the server with PBKDF2_ITERATIONS=1000 during HTTP load tests
```

## 4. Deployment Notes
- Cloud deployment: Render web service connected to Neon PostgreSQL via `DATABASE_URL`.
- Self-hosted deployment: copy `campusdrop.service` to `/etc/systemd/system/`, run `sudo systemctl enable --now campusdrop`, and expose `http://127.0.0.1:8000` over HTTPS (e.g. Tailscale Funnel or Cloudflare Tunnel).

## Known Limitations
- The FIFO bid queue is kept in memory, so Uvicorn must run as a single process (`--workers` should not be used).
- No connection pool, rate limiter, or CSRF token yet (relies on `SameSite=lax` session cookies).
- Temporary `QUEUED` and `REJECTED` ticket results are stored in memory rather than in the database.
