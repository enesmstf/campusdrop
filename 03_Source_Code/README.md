# CampusDrop - Week 2 (Sprint 1 Prototype)

Team: Enes Mustafa Celik (230201169), Bahaullah Oguzhan Caskurlu (230201037)
Tech stack: Python 3, FastAPI, Jinja2, Tailwind CSS, PostgreSQL 16 (psycopg2)

## 1. Create and Seed the Database
Run the two SQL scripts on a clean PostgreSQL database:
```bash
dropdb --if-exists campusdrop_w2
createdb campusdrop_w2
psql -d campusdrop_w2 -v ON_ERROR_STOP=1 -f ../01_schema_updated.sql
psql -d campusdrop_w2 -v ON_ERROR_STOP=1 -f ../02_seed.sql
```

## 2. Run the Web App Locally
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```
Edit `.env` with your local PostgreSQL settings (`DB_HOST`, `DB_NAME=campusdrop_w2`, `DB_USER`, `DB_PASSWORD`, `SECRET_KEY`), then start the server:
```bash
set -a && source .env && set +a
uvicorn main:app --host 127.0.0.1 --port 8000
```
Open `http://127.0.0.1:8000` in a browser.

## 3. Run Unit Tests
Tests use a separate database ending with `_test` (default: `campusdrop_test`):
```bash
createdb campusdrop_test
pytest -v
```

## 4. Demo Accounts (from 02_seed.sql)
- Admin: `admin` / `admin2026`
- Seller: `oguzhan` / `campus2026`
- Students: `enes` / `campus2026`, `zeynep` / `campus2026`, `ayse` / `campus2026`
- Edge case wallets: `melisa_eren` (15.00 TL, no orders), `tuna_karaca` (0.00 TL)

## 5. Implemented CRUD Pages
- **auctions:** Create (`/create`), Read (`/`, `/auction/{auction_id}`), Update (`/auction/{auction_id}/edit`), Delete (`/auction/{auction_id}/delete`).
- **auction_images:** Add, view, update URL, and delete listing photos on `/auction/{auction_id}/edit`.
- **categories:** Create, view, rename, and delete on `/admin` (deleting a category with listings is blocked by `ON DELETE RESTRICT`).
- **users:** Register (`/register`), view and edit profile (`/profile`), delete user on `/admin` (blocked by `ON DELETE RESTRICT` if orders exist).
- **watchlists (M:N):** Add or remove followed items (`/watchlist/toggle/{auction_id}`) and filter them on `/?only_watchlist=true`.
