# Proyek Akhir: Analisis Transaksi Kantin Real-Time

Kafka -> Spark Structured Streaming -> Iceberg (MinIO) -> ClickHouse -> Metabase

## Menjalankan (di folder ini)
    docker compose up -d
    docker compose ps
    docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic kantin_uji --partitions 1
    docker compose exec spark bash /home/iceberg/lab/scripts/run_pipeline.sh

Di terminal lain (tunggu pipeline siap):

    docker compose exec tools python scripts/generator.py --file data/transaksi.jsonl

Hasil yang diharapkan: Bronze 5, Silver 3, Rejected 2, pendapatan 25000.

    docker compose exec clickhouse clickhouse-client --user labadmin --password clickhouse-lab-only -q "SELECT sum(sukses), sum(gagal), sum(unit), sum(pendapatan) FROM kantin.penjualan FINAL WHERE sesi='latihan'"

Lalu kirim T005 (total harus jadi 30000):

    docker compose exec tools python scripts/generator.py --file data/tambahan.jsonl

Hentikan: `docker compose down` (tambahkan `-v` untuk MENGHAPUS semua data).

## Dashboard (Metabase, http://localhost:3000)
Tambah database ClickHouse: host `clickhouse`, port `8123`, database `kantin`, user `dashboard`, password `dashboard-lab-only`.
Buat pertanyaan SQL dari `sql/analisis.sql`. Filter: ganti `sesi='latihan'` menjadi `sesi={{sesi}}`,
dan tambahkan filter gerai dengan `[[AND gerai={{gerai}}]]`. Aktifkan auto-refresh 1 menit.

## Uji volume (1 juta baris)
    docker compose exec -T clickhouse clickhouse-client --user labadmin --password clickhouse-lab-only --multiquery --time < sql/uji_volume.sql
(Di PowerShell: `Get-Content sql/uji_volume.sql | docker compose exec -T clickhouse ...`)
Catat CPU/RAM dengan `docker stats`.

## Uji beban 15 menit
    docker compose exec tools python scripts/generator.py --rate 10  --duration 300 --sesi beban_01 --start 1
    docker compose exec tools python scripts/generator.py --rate 50  --duration 300 --sesi beban_01 --start 3001
    docker compose exec tools python scripts/generator.py --rate 100 --duration 300 --sesi beban_01 --start 18001
Jalankan berurutan (jeda antar perintah sangat singkat; bila dosen meminta benar-benar tanpa jeda, gabungkan jadi satu jadwal laju di generator).
Pantau http://localhost:4040 (tab Structured Streaming).

## Uji pemulihan
1. Jalankan generator (`--sesi pulih_01`), lalu hentikan pipeline dengan Ctrl+C. Generator tetap jalan.
2. Pastikan proses Spark benar-benar berhenti, lalu jalankan lagi `run_pipeline.sh` (checkpoint sama).
3. Cocokkan jumlah terkirim dengan `sum(sukses)+sum(gagal)` untuk sesi itu.

## Snapshot / time travel (Spark SQL)
    SELECT * FROM demo.kantin.silver.snapshots;
    SELECT count(*) FROM demo.kantin.silver VERSION AS OF <snapshot_id>;

## Kebijakan data terlambat
Semua pesan terlambat tetap diterima; rekap menit terkait dihitung ulang dari Silver.

## Status pengujian
Sudah diuji: logika validasi, deduplikasi, pengulangan batch, rekap, dan total (Spark lokal + tabel Parquet sebagai
pengganti Iceberg, chDB sebagai pengganti ClickHouse).
BELUM diuji: Docker Compose, koneksi Kafka, Iceberg/MinIO, Metabase, generator, dan uji beban.

## Cek tabel Iceberg
    docker compose exec spark spark-sql --conf spark.sql.catalog.demo.s3.path-style-access=true -e "SELECT count(*) FROM demo.kantin.silver"

## Uji data terlambat dan perbandingan snapshot
1. `docker compose exec tools python scripts/generator.py --file data/terlambat_1.jsonl`, tunggu BATCH selesai.
2. Catat snapshot_id terakhir: `SELECT committed_at, snapshot_id FROM demo.kantin.silver.snapshots ORDER BY committed_at`
3. `docker compose exec tools python scripts/generator.py --file data/terlambat_2.jsonl` (waktu kejadian 12:00:50).
4. Di ClickHouse: pendapatan menit 12:00 sesi `terlambat` naik dari 10000 menjadi 15000.
5. Catat snapshot_id baru, lalu bandingkan: `SELECT count(*) FROM demo.kantin.silver VERSION AS OF <id>` (selisih 1 baris).

Toleransi yang diamati dalam uji ini 2 menit; pesan di luar batas itu juga tetap diterima.

## Latensi sampai ClickHouse (jalankan saat uji beban)
    docker compose exec tools python scripts/latensi.py --kali 10 --jeda 30
Hasil di `hasil/latensi.csv`. Latensi di dashboard = angka ini ditambah jeda auto-refresh Metabase.
