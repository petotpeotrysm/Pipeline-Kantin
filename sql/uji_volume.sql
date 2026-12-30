-- Jalankan untuk N = 100000, 500000, 1000000 (ganti angka di numbers()).
CREATE TABLE IF NOT EXISTS kantin.penjualan_uji AS kantin.penjualan;
TRUNCATE TABLE kantin.penjualan_uji;
INSERT INTO kantin.penjualan_uji
SELECT 'volume', toDateTime('2025-01-01 00:00:00') + number*60, if(number%2=0,'A','B'),
       if(number%3=0,'M02','M01'), if(number%5=0,'qris','tunai'), if(number%3=0,'Nasi goreng','Es teh'),
       1, 0, 1, if(number%3=0,15000,5000), 1
FROM numbers(100000);
SELECT count() FROM kantin.penjualan_uji;
-- Kueri yang diukur (3 kali, ambil median):
SELECT gerai, nama_menu, sum(unit), sum(pendapatan) FROM kantin.penjualan_uji FINAL GROUP BY gerai, nama_menu;
