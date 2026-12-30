# CampusDrop

Kampüs içi gerçek zamanlı açık artırma + Flash Drop (sınırlı stok) platformu.
FastAPI + PostgreSQL + Jinja2/Tailwind (yerel derlenmiş CSS). Raspberry Pi 4 üzerinde çalışacak şekilde tasarlandı.

## Canlı Yayın Adresleri
- **Bulut (7/24 Erişim — Render + Neon):** https://campusdrop-60bt.onrender.com/
- **Raspberry Pi 4 (Tailscale Funnel):** https://campusdrop.birman-uaru.ts.net *(ev ortamındaki cihaz kapalı olduğunda bulut adresini kullanın)*

## 1. Veritabanı
```bash
sudo -u postgres psql -c "CREATE USER campususer WITH PASSWORD 'degistir';"
sudo -u postgres createdb -O campususer campusdrop
sudo -u postgres createdb -O campususer campusdrop_test   # yalnızca testler için
psql -h localhost -U campususer -d campusdrop -f schema.sql
psql -h localhost -U campususer -d postgres -c "SHOW timezone;"   # saat dilimini kontrol edin
```
> Üretimde `drop_all.sql` ve `schema.sql` dosyalarını TEKRAR çalıştırmayın (veriyi siler / çakışır).

## 2. Kurulum
```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env     # değerleri düzenleyin
set -a; source .env; set +a
ADMIN_PASSWORD='en-az-8-karakter' python init_db.py            # yönetici hesabı
ADMIN_PASSWORD='...' DEMO_PASSWORD='demo1234' python init_db.py --demo   # (isteğe bağlı) demo veri
uvicorn main:app --host 127.0.0.1 --port 8000     # TEK süreç
```

## 3. Testler
```bash
pytest -v                      # 24 test, campusdrop_test veritabanında
python load_test.py            # DB katmanı: kilit açık/kapalı karşılaştırması (80 iş parçacığı)
python http_load_test.py --base http://127.0.0.1:8000 --users 500 --stock 10
# yük testi için sunucuyu PBKDF2_ITERATIONS=1000 ile başlatın
```

## 4. Yayın (systemd + Cloudflare Tunnel)
`campusdrop.service` dosyasını `/etc/systemd/system/` altına kopyalayıp `sudo systemctl enable --now campusdrop`.
Alan adı için Cloudflare adlandırılmış tünel (`cloudflared tunnel`) ile `http://127.0.0.1:8000` adresine yönlendirin.

## Sınırlamalar
- Teklif kuyruğu bellektedir: tek süreç gerekir, yeniden başlatmada bekleyen teklifler kaybolur.
- Bağlantı havuzu, hız sınırlama ve CSRF belirteci yok (yalnızca SameSite=lax çerezi).
- QUEUED/REJECTED sonuçları bellekte tutulur, veritabanında değil.
- Swagger (`/docs`) CDN erişimi gerektirir.
