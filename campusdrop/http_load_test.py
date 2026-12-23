"""
Uçtan uca HTTP yük testi (kuyruk dahil): çalışan sunucuya aynı anda yüzlerce gerçek HTTP isteği gönderir.

Önkoşul: sunucu çalışıyor olmalı. Yük testinde parola özeti maliyetini düşürmek için sunucuyu şöyle başlatın:
    PBKDF2_ITERATIONS=1000 uvicorn main:app --host 0.0.0.0 --port 8000
Çalıştırma (tercihen Pi ile aynı yerel ağdaki başka bir bilgisayardan):
    python http_load_test.py --base http://PI-ADRESI:8000 --users 500 --stock 10

Test şunları doğrular:
  1) Flash Drop: --stock adetlik üründe tam --stock satış yapılır, fazlası reddedilir (0 overbooking).
  2) Açık artırma: yüzlerce eşzamanlı teklifin sonunda tek kazanan vardır ve güncel fiyat en yüksek kabul edilen tekliftir.
"""
import argparse
import asyncio
import random
import statistics
import time
import uuid

import httpx


async def register(client, name, sem):
    async with sem:
        r = await client.post("/register", data={
            "username": name, "email": f"{name}@loadtest.local", "password": "loadtest-pw", "birth_year": 2003,
        })
        cookie = r.cookies.get("session")
        if not cookie:
            raise RuntimeError(f"Kayıt başarısız ({name}): HTTP {r.status_code}")
        return cookie


async def create_listing(client, cookie, **fields):
    r = await client.post("/create", data=fields, headers={"Cookie": f"session={cookie}"})
    if r.status_code != 303:
        raise RuntimeError(f"İlan oluşturulamadı: HTTP {r.status_code} {r.text[:120]}")
    return int(r.headers["location"].rsplit("/", 1)[1])


async def post_bid(client, cookie, auction_id, amount):
    t0 = time.perf_counter()
    r = await client.post("/api/bid", data={"auction_id": auction_id, "bid_amount": amount}, headers={"Cookie": f"session={cookie}"})
    return time.perf_counter() - t0, r.json()


async def wait_results(client, tickets, timeout=180):
    pending, results, t0 = set(tickets), {}, time.perf_counter()
    while pending and time.perf_counter() - t0 < timeout:
        batch = list(pending)[:100]
        responses = await asyncio.gather(*[client.get(f"/api/bid-result/{t}") for t in batch])
        for ticket, resp in zip(batch, responses):
            data = resp.json()
            if data["status"] != "PENDING":
                results[ticket] = data
                pending.discard(ticket)
        if pending:
            await asyncio.sleep(0.2)
    return results, time.perf_counter() - t0, len(pending)


def p(values, q):
    s = sorted(values)
    return s[min(len(s) - 1, int(q * len(s)))]


async def main(args):
    run_id = uuid.uuid4().hex[:6]
    limits = httpx.Limits(max_connections=300, max_keepalive_connections=300)
    async with httpx.AsyncClient(base_url=args.base, timeout=180, limits=limits) as client:
        sem = asyncio.Semaphore(40)
        t0 = time.perf_counter()
        seller = await register(client, f"seller_{run_id}", sem)
        buyers = await asyncio.gather(*[register(client, f"b{run_id}_{i}", sem) for i in range(args.users)])
        print(f"{args.users} alıcı + 1 satıcı kaydedildi ({time.perf_counter() - t0:.1f} sn)")

        # ---------- 1) FLASH DROP ----------
        flash_id = await create_listing(client, seller, category_id=5, title=f"Yük testi Flash Drop {run_id}", description="test",
                                        image_urls="", sale_type="FLASH_DROP", start_price="50", stock_count=args.stock, duration_minutes=60)
        t0 = time.perf_counter()
        out = await asyncio.gather(*[post_bid(client, c, flash_id, "50") for c in buyers])
        post_total = time.perf_counter() - t0
        lat = [o[0] * 1000 for o in out]
        print(f"\n[FLASH DROP] stok={args.stock}, {args.users} eşzamanlı POST /api/bid")
        print(f"  İstek yanıt süresi: toplam {post_total:.2f} sn | ortanca {statistics.median(lat):.0f} ms | p95 {p(lat, .95):.0f} ms | en yavaş {max(lat):.0f} ms")
        print(f"  Hepsi kuyruğa alındı (QUEUED): {all(o[1].get('status') == 'QUEUED' for o in out)}")
        results, drain, left = await wait_results(client, [o[1]["ticket_id"] for o in out])
        accepted = sum(1 for r in results.values() if r["status"] == "ACCEPTED")
        status = (await client.get(f"/api/status/{flash_id}")).json()
        print(f"  Kuyruğun boşalma süresi: {drain:.2f} sn | sonuçsuz kalan istek: {left}")
        print(f"  Satılan (ACCEPTED): {accepted} | Reddedilen: {len(results) - accepted}")
        print(f"  Sunucu durumu: stok={status['stock_count']} durum={status['status']}")
        flash_ok = accepted == args.stock and status["stock_count"] == 0 and left == 0
        print("  SONUÇ:", f"TAM {args.stock} SATIŞ, 0 OVERBOOKING" if flash_ok else "HATA: beklenen sonuç alınamadı")

        # ---------- 2) AÇIK ARTIRMA ----------
        auction_id = await create_listing(client, seller, category_id=4, title=f"Yük testi açık artırma {run_id}", description="test",
                                          image_urls="", sale_type="AUCTION", start_price="100", stock_count=1, duration_minutes=60)
        amounts = random.sample(range(101, 101 + args.users * 3), args.users)
        t0 = time.perf_counter()
        out = await asyncio.gather(*[post_bid(client, c, auction_id, str(a)) for c, a in zip(buyers, amounts)])
        post_total = time.perf_counter() - t0
        lat = [o[0] * 1000 for o in out]
        print(f"\n[AÇIK ARTIRMA] {args.users} eşzamanlı teklif (hepsi farklı tutar)")
        print(f"  İstek yanıt süresi: toplam {post_total:.2f} sn | ortanca {statistics.median(lat):.0f} ms | p95 {p(lat, .95):.0f} ms")
        results, drain, left = await wait_results(client, [o[1]["ticket_id"] for o in out])
        accepted_amounts = [float(a) for a, r in zip([str(x) for x in amounts], [results.get(o[1]["ticket_id"], {}) for o in out]) if r.get("status") == "ACCEPTED"]
        status = (await client.get(f"/api/status/{auction_id}")).json()
        print(f"  Kuyruğun boşalma süresi: {drain:.2f} sn | sonuçsuz kalan istek: {left}")
        print(f"  Kabul edilen (ara dahil): {len(accepted_amounts)} | reddedilen: {args.users - len(accepted_amounts)}")
        print(f"  Güncel fiyat: {status['current_price']:.2f} ₺ | gönderilen en yüksek teklif: {max(amounts)} ₺")
        auction_ok = left == 0 and status["current_price"] == float(max(amounts))
        print("  SONUÇ:", "EN YÜKSEK TEKLİF KAZANDI (TEK LİDER)" if auction_ok else "HATA: beklenen sonuç alınamadı")
        return 0 if (flash_ok and auction_ok) else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:8000")
    parser.add_argument("--users", type=int, default=500)
    parser.add_argument("--stock", type=int, default=10)
    raise SystemExit(asyncio.run(main(parser.parse_args())))
