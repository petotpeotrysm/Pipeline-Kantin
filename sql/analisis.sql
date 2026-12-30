-- 1. Lima indikator (KPI)
SELECT sum(sukses)+sum(gagal) AS transaksi_valid, sum(sukses) AS bayar_sukses, sum(unit) AS barang_terjual,
       sum(pendapatan) AS pendapatan, round(100*sum(gagal)/nullIf(sum(sukses)+sum(gagal),0),2) AS persen_gagal
FROM kantin.penjualan FINAL WHERE sesi='latihan';
-- 2. Pendapatan per menit (garis)
SELECT menit, sum(pendapatan) AS total FROM kantin.penjualan FINAL WHERE sesi='latihan' GROUP BY menit ORDER BY menit;
-- 3. Unit terjual per menu (batang)
SELECT nama_menu, sum(unit) AS total_unit FROM kantin.penjualan FINAL WHERE sesi='latihan' GROUP BY nama_menu ORDER BY total_unit DESC;
-- 4. Status pembayaran (lingkaran)
SELECT 'sukses' AS status, sum(sukses) AS n FROM kantin.penjualan FINAL WHERE sesi='latihan'
UNION ALL SELECT 'gagal', sum(gagal) FROM kantin.penjualan FINAL WHERE sesi='latihan';
-- 5. Pendapatan per gerai (batang)
SELECT gerai, sum(pendapatan) AS total FROM kantin.penjualan FINAL WHERE sesi='latihan' GROUP BY gerai ORDER BY gerai;
-- 6. Transaksi per cara bayar (batang)
SELECT pembayaran, sum(sukses)+sum(gagal) AS n FROM kantin.penjualan FINAL WHERE sesi='latihan' GROUP BY pembayaran;
-- 7. Peringatan: gagal di atas 10% (hasil kosong = aman)
SELECT gerai, round(100*sum(gagal)/(sum(sukses)+sum(gagal)),2) AS persen_gagal
FROM kantin.penjualan FINAL WHERE sesi='latihan' GROUP BY gerai HAVING persen_gagal > 10;
