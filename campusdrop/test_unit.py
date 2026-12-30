"""CampusDrop birim ve eşzamanlılık testleri (yalnızca *_test veritabanında çalışır).
Çalıştırma:  createdb -O campususer campusdrop_test   (bir kez)   ->   pytest -v
"""
import threading
from datetime import date
from decimal import Decimal as D

import pytest

import main


def test_seller_cannot_bid_own_item(h):
    seller = h.user()
    a = h.auction(seller)
    r = h.bid(a, seller, 150)
    assert r["status"] == "REJECTED" and "Kendi" in r["message"]


def test_bid_must_exceed_current_price_and_balance(h):
    seller, rich, poor = h.user(), h.user(1000), h.user(50)
    a = h.auction(seller, price=100)
    assert h.bid(a, rich, 100)["status"] == "REJECTED"                  # güncel fiyata eşit
    assert h.bid(a, poor, 120)["status"] == "REJECTED"                  # bakiye yetersiz
    assert h.wallet(poor) == (D("50.00"), D("0.00"))                    # reddedilen teklif bakiyeye dokunmaz


def test_escrow_lock_release_and_anti_sniping(h):
    seller, u1, u2 = h.user(), h.user(1000), h.user(1000)
    a = h.auction(seller, price=100, seconds=20)                        # bitişe 20 sn var (< 30 sn)
    end_before = h.q("SELECT end_time FROM auctions WHERE id=%s;", (a,))[0]["end_time"]

    assert h.bid(a, u1, 200)["status"] == "ACCEPTED"
    assert h.wallet(u1) == (D("800.00"), D("200.00"))                   # bloke edildi
    end_after = h.q("SELECT end_time FROM auctions WHERE id=%s;", (a,))[0]["end_time"]
    assert (end_after - end_before).total_seconds() == 60               # Anti-Sniping: +1 dk

    assert h.bid(a, u2, 300)["status"] == "ACCEPTED"
    assert h.wallet(u1) == (D("1000.00"), D("0.00"))                    # önceki liderin blokesi iade edildi
    assert h.wallet(u2) == (D("700.00"), D("300.00"))


def test_trigger_updates_price_and_logs_escrow(h):
    seller, u = h.user(), h.user(1000)
    a = h.auction(seller, price=100)
    assert h.bid(a, u, 250)["status"] == "ACCEPTED"
    assert h.q("SELECT current_price FROM auctions WHERE id=%s;", (a,))[0]["current_price"] == D("250.00")
    logs = h.q("SELECT tx_type, amount FROM wallet_transactions WHERE user_id=%s AND auction_id=%s;", (u, a))
    assert [(r["tx_type"], r["amount"]) for r in logs] == [("ESCROW_LOCK", D("250.00"))]


@pytest.mark.parametrize("bad", ["nan", "NaN", "inf", "-inf", "-5", "0", "abc", "", "1e400", "10000000"])
def test_invalid_amounts_are_rejected(h, bad):
    seller, u = h.user(), h.user(1000)
    a = h.auction(seller, price=100)
    r = h.bid(a, u, bad)
    assert r["status"] == "REJECTED"
    assert h.wallet(u) == (D("1000.00"), D("0.00"))
    assert h.q("SELECT current_price FROM auctions WHERE id=%s;", (a,))[0]["current_price"] == D("100.00")


def test_bid_after_expiry_is_rejected(h):
    seller, u = h.user(), h.user(1000)
    a = h.auction(seller)
    h.expire(a)
    assert h.bid(a, u, 500)["status"] == "REJECTED"


def test_leader_can_raise_own_bid_with_own_locked_funds(h):
    seller, u = h.user(), h.user(500)
    a = h.auction(seller, price=100)
    assert h.bid(a, u, 400)["status"] == "ACCEPTED"                     # 100 serbest, 400 bloke
    assert h.bid(a, u, 480)["status"] == "ACCEPTED"                     # kendi blokesi sayılır (100 + 400 >= 480)
    assert h.wallet(u) == (D("20.00"), D("480.00"))


def test_settlement_pays_seller_and_creates_order(h):
    seller, winner = h.user(0), h.user(1000)
    a = h.auction(seller, price=100)
    h.bid(a, winner, 300)
    total_before = h.money([seller, winner])
    h.expire(a)
    conn = main.get_db()
    main.finalize_expired_auctions(conn)
    conn.close()

    assert h.wallet(winner) == (D("700.00"), D("0.00"))
    assert h.wallet(seller) == (D("300.00"), D("0.00"))                 # satıcıya ödeme yapıldı
    assert h.money([seller, winner]) == total_before                    # toplam para korunur
    assert h.q("SELECT status FROM auctions WHERE id=%s;", (a,))[0]["status"] == "COMPLETED"
    assert h.q("SELECT status FROM bids WHERE auction_id=%s;", (a,))[0]["status"] == "WINNER"
    assert h.q("SELECT COUNT(*) c FROM vw_weekly_winners WHERE auction_id=%s;", (a,))[0]["c"] == 1


def test_concurrent_settlement_is_safe(h):
    """8 iş parçacığı aynı ilanı aynı anda sonuçlandırmaya çalışır: yalnızca biri uygular."""
    seller, winner = h.user(0), h.user(2000)
    x, y = h.auction(seller, price=100), h.auction(seller, price=100)
    h.bid(x, winner, 400)
    h.bid(y, winner, 300)                                               # kazananın toplam blokesi 700
    h.expire(y)
    errors, barrier = [], threading.Barrier(8)

    def run():
        conn = main.get_db()
        try:
            barrier.wait()
            main.settle_auction(conn, y)
        except Exception as exc:                                        # pragma: no cover
            errors.append(repr(exc))
        finally:
            conn.close()

    threads = [threading.Thread(target=run) for _ in range(8)]
    [t.start() for t in threads]
    [t.join() for t in threads]

    assert errors == []
    assert h.wallet(winner) == (D("1300.00"), D("400.00"))              # yalnızca Y'nin 300 ₺'si düşüldü
    assert h.wallet(seller) == (D("300.00"), D("0.00"))
    assert h.q("SELECT COUNT(*) c FROM wallet_transactions WHERE auction_id=%s AND tx_type='SETTLEMENT';", (y,))[0]["c"] == 1


def test_flash_drop_stock_limit_orders_and_seller_income(h):
    seller = h.user(0)
    buyers = [h.user(500) for _ in range(6)]
    a = h.auction(seller, sale_type="FLASH_DROP", price=50, stock=3)
    replies = [h.bid(a, b, 50) for b in buyers]
    results = [r["status"] for r in replies]
    assert results.count("ACCEPTED") == 3 and results.count("REJECTED") == 3
    assert all("stok tükendi" in r["message"] for r in replies if r["status"] == "REJECTED")
    auction = h.q("SELECT stock_count, status FROM auctions WHERE id=%s;", (a,))[0]
    assert auction["stock_count"] == 0 and auction["status"] == "COMPLETED"
    assert h.q("SELECT COUNT(*) c FROM orders WHERE auction_id=%s;", (a,))[0]["c"] == 3
    assert h.wallet(seller) == (D("150.00"), D("0.00"))
    assert h.money([seller] + buyers) == D("3000.00")                   # toplam para değişmedi


def test_flash_drop_one_per_user(h):
    seller, buyer = h.user(0), h.user(500)
    a = h.auction(seller, sale_type="FLASH_DROP", price=50, stock=5)
    assert h.bid(a, buyer, 50)["status"] == "ACCEPTED"
    second = h.bid(a, buyer, 50)
    assert second["status"] == "REJECTED" and "limit" in second["message"]


def test_expired_flash_drop_with_stock_is_completed(h):
    seller = h.user(0)
    a = h.auction(seller, sale_type="FLASH_DROP", price=50, stock=5)
    h.expire(a)
    conn = main.get_db()
    main.finalize_expired_auctions(conn)
    conn.close()
    assert h.q("SELECT status FROM auctions WHERE id=%s;", (a,))[0]["status"] == "COMPLETED"


def test_cancel_auction_releases_escrow(h):
    seller, u = h.user(0), h.user(1000)
    a = h.auction(seller, price=100)
    h.bid(a, u, 400)
    conn = main.get_db()
    assert main.cancel_auction(conn, a) == "CANCELLED"
    assert main.cancel_auction(conn, a) == "NOT_ACTIVE"                 # ikinci iptal etkisizdir
    conn.close()
    assert h.wallet(u) == (D("1000.00"), D("0.00"))


def test_age_is_derived_in_view(h):
    uid = h.user(birth_year=2000)
    age = h.q("SELECT age FROM vw_user_profiles WHERE id=%s;", (uid,))[0]["age"]
    assert age == date.today().year - 2000


def test_password_hash_is_salted_and_verifiable():
    a, b = main.hash_password("gizli-sifre"), main.hash_password("gizli-sifre")
    assert a != b                                                       # her özet farklı tuz içerir
    assert main.verify_password("gizli-sifre", a)
    assert not main.verify_password("yanlis", a)
    assert not main.verify_password("gizli-sifre", "bozuk-format")


def test_to_money_rounds_and_rejects_boundaries():
    assert main.to_money("125.456") == D("125.46")
    assert main.to_money("0.01") == D("0.01")
    for bad in ("0", "-0.01", "10000000", "nan", "inf"):
        with pytest.raises(ValueError):
            main.to_money(bad)


def test_verify_password_empty_and_tampered_digest():
    hashed = main.hash_password("campus2026")
    tampered = hashed[:-1] + ("0" if hashed[-1] != "0" else "1")
    assert not main.verify_password("", hashed)
    assert not main.verify_password("campus2026", "")
    assert not main.verify_password("campus2026", tampered)
