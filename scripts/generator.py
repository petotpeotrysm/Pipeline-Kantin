"""Kirim transaksi ke Kafka: dari berkas JSONL, atau acak dengan laju tertentu."""
import argparse, json, random, time
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer

p = argparse.ArgumentParser()
p.add_argument("--file", help="kirim isi berkas, satu baris = satu pesan")
p.add_argument("--rate", type=int, default=10, help="pesan per detik")
p.add_argument("--duration", type=int, default=60, help="lama kirim (detik)")
p.add_argument("--sesi", default="beban_01")
p.add_argument("--start", type=int, default=1, help="nomor ID awal")
p.add_argument("--topic", default="kantin_uji")
a = p.parse_args()

producer = KafkaProducer(bootstrap_servers="kafka:9092", acks="all", retries=5)

def kirim(teks):
    producer.send(a.topic, teks.encode("utf-8"))

if a.file:
    with open(a.file, encoding="utf-8") as f:
        for baris in filter(str.strip, f):
            kirim(baris.strip())
            print("kirim:", baris.strip())
else:
    wita = timezone(timedelta(hours=8))
    nomor = a.start
    mulai = time.monotonic()
    for detik in range(a.duration):
        for _ in range(a.rate):
            kirim(json.dumps({
                "id_transaksi": f"U{nomor:06d}",
                "kode_menu": random.choice(["M01", "M02"]),
                "waktu": datetime.now(wita).isoformat(timespec="seconds"),
                "jumlah": random.randint(1, 3),
                "status": random.choices(["sukses", "gagal"], [95, 5])[0],
                "pembayaran": random.choice(["tunai", "qris"]),
                "gerai": random.choice(["A", "B"]),
                "kasir": random.choice(["K01", "K02"]),
                "jenis_pesanan": random.choice(["bungkus", "makan di tempat"]),
                "sesi": a.sesi,
            }))
            nomor += 1
        producer.flush()
        print(f"detik {detik + 1}: total terkirim {nomor - a.start}", flush=True)
        time.sleep(max(0, mulai + detik + 1 - time.monotonic()))
producer.flush()
producer.close()
