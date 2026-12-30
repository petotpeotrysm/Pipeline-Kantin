CREATE DATABASE IF NOT EXISTS kantin;
CREATE TABLE IF NOT EXISTS kantin.penjualan (
  sesi String, menit DateTime('Asia/Makassar'), gerai String, kode_menu String, pembayaran String,
  nama_menu String, sukses UInt64, gagal UInt64, unit UInt64, pendapatan UInt64, versi UInt64
) ENGINE = ReplacingMergeTree(versi)
ORDER BY (sesi, menit, gerai, kode_menu, pembayaran);
