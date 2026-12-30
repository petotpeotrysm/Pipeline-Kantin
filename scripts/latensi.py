"""Ukur waktu dari kirim ke Kafka sampai data terbaca di ClickHouse."""
import argparse, csv, json, os, time, urllib.parse, urllib.request
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer

p = argparse.ArgumentParser()
p.add_argument("--kali", type=int, default=5)
p.add_argument("--jeda", type=int, default=15, help="detik antar pengukuran")
a = p.parse_args()

producer = KafkaProducer(bootstrap_servers="kafka:9092", acks="all")
wita = timezone(timedelta(hours=8))
os.makedirs("hasil", exist_ok=True)
baru = not os.path.exists("hasil/latensi.csv")

def hitung(sesi):
    q = urllib.parse.urlencode({"query": f"SELECT count() FROM kantin.penjualan WHERE sesi='{sesi}'"})
    req = urllib.request.Request("http://clickhouse:8123/?" + q, headers={
        "X-ClickHouse-User": "labadmin",
        "X-ClickHouse-Key": os.getenv("CLICKHOUSE_PASSWORD", "clickhouse-lab-only")})
    return int(urllib.request.urlopen(req, timeout=10).read())

with open("hasil/latensi.csv", "a", newline="") as f:
    w = csv.writer(f)
    if baru:
        w.writerow(["waktu_kirim", "sesi", "latensi_detik"])
    for i in range(a.kali):
        sesi = f"latensi_{time.time_ns()}"
        kirim = datetime.now(wita)
        mulai = time.monotonic()
        producer.send("kantin_uji", json.dumps({
            "id_transaksi": "L001", "kode_menu": "M01", "waktu": kirim.isoformat(timespec="seconds"),
            "jumlah": 1, "status": "sukses", "pembayaran": "tunai", "gerai": "A", "kasir": "K01",
            "jenis_pesanan": "bungkus", "sesi": sesi}).encode("utf-8"))
        producer.flush()
        while hitung(sesi) == 0 and time.monotonic() - mulai < 300:
            time.sleep(0.5)
        hasil = round(time.monotonic() - mulai, 1) if hitung(sesi) else "lebih dari 300"
        w.writerow([kirim.isoformat(timespec="seconds"), sesi, hasil])
        f.flush()
        print(f"pengukuran {i + 1}: {hasil} detik")
        time.sleep(a.jeda)
