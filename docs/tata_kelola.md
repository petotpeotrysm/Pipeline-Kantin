# Alur data, asal KPI, dan hak akses

```mermaid
flowchart LR
  G[Generator Python] -->|topik kantin_uji| K[Kafka]
  K --> S[Spark Structured Streaming]
  M[(menu.csv)] --> S
  S --> B[(demo.kantin.bronze)]
  S --> V[(demo.kantin.silver)]
  S --> R[(demo.kantin.rejected)]
  V --> O[(demo.kantin.gold)]
  O --> C[(ClickHouse kantin.penjualan)]
  C --> D[Metabase: indikator dan grafik]
```
Tabel Iceberg disimpan di MinIO, bucket `warehouse`.

## Asal KPI pendapatan
grafik -> `sum(pendapatan)` di `kantin.penjualan` -> Gold -> Silver -> `jumlah` x `harga_satuan` (menu.csv),
hanya untuk `status = sukses`. Tidak ada diskon pada struktur data ini.

## Matriks akses (kondisi saat ini)
| Pelaku | Kafka | MinIO/Iceberg | ClickHouse |
|---|---|---|---|
| Generator | tulis | - | - |
| Spark | baca | baca, tulis (akun admin MinIO) | tulis (akun admin) |
| Dashboard (user `dashboard`) | - | - | hanya SELECT pada `kantin.*` |
| Admin kelompok | penuh | penuh | penuh |

Keterbatasan: Kafka tanpa autentikasi; Spark memakai akun admin. Usulan: buat akun khusus Spark.

## Privasi
Semua data fiktif; kasir hanya berupa kode. Kata sandi nyata ditaruh di `.env` (tidak diunggah).
Nilai bawaan di berkas konfigurasi hanya untuk lab lokal.
