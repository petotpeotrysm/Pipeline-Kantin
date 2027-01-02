# Analisis Data Transaksi Real-Time: Kantin Kampus

Proyek akhir Analitik dan Skalabilitas Data. Angka di dashboard berubah setiap ada transaksi baru.

**Anggota:** Gede Andika Ardana, I Komang Andika Surya Saputra

## Alur data

```mermaid
flowchart LR
  G[Generator Python] --> K[Kafka: kantin_uji]
  K --> S[Spark Structured Streaming]
  M[(menu.csv)] --> S
  S --> B[(Bronze)]
  S --> V[(Silver)]
  S --> R[(Rejected)]
  V --> O[(Gold)]
  O --> C[(ClickHouse)]
  C --> D[Metabase]
```
Tabel Bronze, Silver, Gold, dan Rejected berformat Iceberg dan tersimpan di MinIO.

## Prasyarat
- Docker Desktop (Compose v2), memori untuk Docker sekitar 8 GB.
- Internet saat pertama kali (mengunduh image, paket Python, dan konektor Kafka).
- Port kosong: 3000, 4040, 8088, 8123, 8181, 8888, 9000, 9001, 19000, 19092.
- Matikan dulu container praktikum lain yang memakai nama `lab-*`.

## Isi folder
| Lokasi | Isi |
|---|---|
| `docker-compose.yml` | semua layanan |
| `scripts/generator.py` | pengirim transaksi |
| `scripts/pipeline.py`, `run_pipeline.sh` | pemrosesan Spark dan skema tabel Iceberg |
| `scripts/latensi.py` | pengukur latensi |
| `scripts/dashboard.py` | pembuat dashboard Metabase |
| `sql/` | skema ClickHouse, kueri analisis, uji volume |
| `data/` | menu dan pesan contoh |
| `docs/tata_kelola.md` | asal data dan matriks akses |

## Menjalankan
Semua perintah dijalankan dari folder proyek.

1. Nyalakan layanan, lalu periksa statusnya (`minio-init` berstatus exited itu normal).

       docker compose up -d
       docker compose ps

2. Buat topik (cukup sekali).

       docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic kantin_uji --partitions 1

3. Jalankan pipeline dan biarkan terminalnya terbuka.

       docker compose exec spark bash /home/iceberg/lab/scripts/run_pipeline.sh

4. Di terminal kedua, kirim lima pesan contoh.

       docker compose exec tools python scripts/generator.py --file data/transaksi.jsonl

5. Buat dashboard (sekali saja, setelah Metabase siap, sekitar 2 menit).

       docker compose exec tools python scripts/dashboard.py

   Buka http://localhost:3000. Email dan kata sandi lab tercetak di akhir skrip.

## Contoh masukan dan hasil yang seharusnya muncul
Satu baris `data/transaksi.jsonl`:

    {"id_transaksi": "T001", "kode_menu": "M01", "waktu": "2026-12-20T12:00:10+08:00", "jumlah": 2, "status": "sukses", "pembayaran": "tunai", "gerai": "A", "kasir": "K01", "jenis_pesanan": "bungkus", "sesi": "latihan"}

Lima pesan berisi T001, T002, salinan T001, T003 (jumlah -1), dan T004 (pembayaran gagal).

| Pemeriksaan | Hasil |
|---|---|
| Bronze / Silver / Rejected / Gold | 5 / 3 / 2 / 3 |
| Sukses / gagal / unit / pendapatan | 2 / 1 / 3 / 25000 |

Setelah `--file data/tambahan.jsonl` (T005): transaksi valid 4, sukses 3, unit 4, pendapatan 30000, gagal 25%.

Cek tabel Iceberg:

    docker compose exec spark spark-sql --conf spark.sql.catalog.demo.s3.path-style-access=true -e "SELECT count(*) FROM demo.kantin.silver"

Cek ClickHouse:

    docker compose exec clickhouse clickhouse-client --user labadmin --password clickhouse-lab-only -q "SELECT sum(sukses), sum(gagal), sum(unit), sum(pendapatan) FROM kantin.penjualan FINAL WHERE sesi='latihan'"

## Alamat layanan
| Layanan | Alamat |
|---|---|
| Metabase | http://localhost:3000 |
| Spark UI (saat pipeline hidup) | http://localhost:4040 |
| Kafka UI | http://localhost:8088 |
| MinIO | http://localhost:9001 |

## Menghentikan
1. `Ctrl+C` di terminal pipeline.
2. `docker compose stop` (atau `docker compose down`). Data tetap tersimpan di volume.

`docker compose down -v` **menghapus semua data**. Jika dipakai, hapus juga folder `checkpoints`.

## Pemulihan setelah Spark berhenti
    docker compose restart spark
    docker compose exec spark bash /home/iceberg/lab/scripts/run_pipeline.sh

Checkpoint yang sama dipakai, sehingga pesan yang masuk selama Spark mati tetap diproses.
Batch yang terulang tidak menggandakan data karena penulisan memakai MERGE.

## Pengujian
- **Data terlambat:** kirim `data/terlambat_1.jsonl`, lalu `data/terlambat_2.jsonl`. Menit 12.00 sesi `terlambat` naik dari 10000 ke 15000. Semua pesan terlambat diterima.
- **Volume:** `sql/uji_volume.sql` (ganti angka pada `numbers()` untuk 100.000, 500.000, 1.000.000).
- **Beban:** jalankan generator dengan `--rate 10`, `50`, lalu `100`, masing-masing `--duration 300`, memakai `--sesi` yang sama dan `--start` 1, 3001, 18001.
- **Latensi:** `docker compose exec tools python scripts/latensi.py --kali 25 --jeda 30`

## Hasil pengujian (30 Desember 2026)
| Uji | Hasil |
|---|---|
| Lima pesan | sesuai tabel di atas |
| Median kueri 100 ribu / 500 ribu / 1 juta baris | 9 / 18 / 23 ms |
| Beban 15 menit (beban_02) | 48.000 dari 48.000 tercatat |
| Latensi sampai ClickHouse | median 10,2 detik, satu lonjakan 169,4 detik (penyebab belum diketahui) |
| Pemulihan Spark | 3.000 terkirim, 3.000 di Silver dan ClickHouse |

## Kendala yang pernah muncul
- `UnknownHostException: warehouse.minio` pada `spark-sql`: tambahkan opsi `path-style-access=true` seperti contoh di atas.
- `container name already in use`: hentikan proyek lama, misalnya `docker compose -p praktikum-streaming down`.
- `Connection refused` dari `dashboard.py`: Metabase belum siap, tunggu lalu ulangi.

## Keamanan
Kata sandi bawaan hanya untuk lab lokal. Untuk menggantinya, salin `.env.example` menjadi `.env` sebelum layanan pertama kali dibuat. Berkas `.env` tidak diunggah.
