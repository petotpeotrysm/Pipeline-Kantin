"""Kafka -> Bronze -> Silver/Rejected -> Gold (Iceberg) -> ClickHouse."""
import json, os, time, urllib.request
from pyspark.sql import SparkSession, Window, functions as F

SKEMA = ("id_transaksi STRING, kode_menu STRING, waktu STRING, jumlah LONG, status STRING, "
         "pembayaran STRING, gerai STRING, kasir STRING, jenis_pesanan STRING, sesi STRING")
SUMBER = ["topik", "partisi", "posisi", "waktu_kafka"]   # identitas satu pesan Kafka
KUNCI_GOLD = ["sesi", "menit", "gerai", "kode_menu", "pembayaran"]
NS = os.getenv("NAMESPACE", "demo.kantin")

def buat_tabel(spark):
    asal = "topik STRING, partisi INT, posisi BIGINT, waktu_kafka TIMESTAMP"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NS}")
    for nama, kolom, partisi in [
        ("bronze", f"{asal}, pesan STRING, waktu_masuk TIMESTAMP", "days(waktu_masuk)"),
        ("rejected", f"{asal}, pesan STRING, alasan STRING, waktu_ditolak TIMESTAMP", "days(waktu_ditolak)"),
        ("silver", f"{asal}, id_transaksi STRING, kode_menu STRING, nama_menu STRING, waktu TIMESTAMP, "
                   "menit TIMESTAMP, jumlah BIGINT, status STRING, pembayaran STRING, gerai STRING, kasir STRING, "
                   "jenis_pesanan STRING, sesi STRING, harga_satuan BIGINT, pendapatan BIGINT, waktu_masuk TIMESTAMP",
         "days(waktu)"),
        ("gold", "sesi STRING, menit TIMESTAMP, gerai STRING, kode_menu STRING, pembayaran STRING, "
                 "nama_menu STRING, sukses BIGINT, gagal BIGINT, unit BIGINT, pendapatan BIGINT", "days(menit)"),
    ]:
        spark.sql(f"CREATE TABLE IF NOT EXISTS {NS}.{nama} ({kolom}) USING iceberg PARTITIONED BY ({partisi})")

def gabung(df, tabel, kunci, perbarui=False):
    """MERGE agar aman bila micro-batch diulang setelah Spark mati."""
    view = f"baru_{tabel}"
    df.createOrReplaceTempView(view)
    syarat = " AND ".join(f"t.{k} <=> s.{k}" for k in kunci)
    update = "WHEN MATCHED THEN UPDATE SET * " if perbarui else ""
    df.sparkSession.sql(f"MERGE INTO {NS}.{tabel} t USING {view} s ON {syarat} "
                        f"{update}WHEN NOT MATCHED THEN INSERT *")

def proses(batch, batch_id, menu):
    spark = batch.sparkSession
    batch = batch.persist()
    gabung(batch.withColumn("waktu_masuk", F.current_timestamp()), "bronze", SUMBER)

    d = (batch.withColumn("d", F.from_json("pesan", SKEMA)).select(*SUMBER, "pesan", "d.*")
         .withColumn("status", F.lower(F.trim("status")))
         .withColumn("pembayaran", F.lower(F.trim("pembayaran")))
         .withColumn("waktu", F.to_timestamp("waktu"))
         .join(F.broadcast(menu), "kode_menu", "left"))
    kosong = lambda c: F.col(c).isNull() | (F.trim(F.col(c)) == "")
    d = d.withColumn("alasan",
        F.when(kosong("id_transaksi") | kosong("sesi") | kosong("kode_menu") | kosong("status")
               | kosong("gerai") | kosong("pembayaran"), "kolom wajib kosong / JSON rusak")
         .when(F.col("waktu").isNull(), "waktu tidak terbaca")
         .when(F.col("jumlah").isNull() | (F.col("jumlah") <= 0), "jumlah harus bilangan bulat positif")
         .when(F.col("harga_satuan").isNull(), "kode_menu tidak dikenal")
         .when(~F.col("status").isin("sukses", "gagal"), "status tidak dikenal"))

    # Duplikat di dalam batch yang sama, lalu terhadap kiriman sebelumnya (Silver)
    urut = Window.partitionBy("sesi", "id_transaksi").orderBy("partisi", "posisi")
    valid = d.filter("alasan IS NULL").withColumn("urutan", F.row_number().over(urut))
    lama = spark.table(f"{NS}.silver").select(
        "sesi", "id_transaksi", *[F.col(c).alias("lama_" + c) for c in SUMBER])
    valid = valid.join(lama, ["sesi", "id_transaksi"], "left")
    pesan_sama = F.lit(True)
    for c in SUMBER:
        pesan_sama = pesan_sama & (F.col(c) == F.col("lama_" + c))
    valid = valid.withColumn("ganda", (F.col("urutan") > 1) |
                             (F.col("lama_posisi").isNotNull() & ~pesan_sama)).persist()

    tolak = d.filter("alasan IS NOT NULL").select(*SUMBER, "pesan", "alasan").unionByName(
        valid.filter("ganda").select(*SUMBER, "pesan", F.lit("duplikat").alias("alasan")))
    gabung(tolak.withColumn("waktu_ditolak", F.current_timestamp()), "rejected", SUMBER)

    silver = (valid.filter("NOT ganda")
              .withColumn("menit", F.date_trunc("minute", "waktu"))
              .withColumn("pendapatan", F.when(F.col("status") == "sukses",
                          F.col("jumlah") * F.col("harga_satuan")).otherwise(F.lit(0)).cast("long"))
              .withColumn("waktu_masuk", F.current_timestamp())
              .select(spark.table(f"{NS}.silver").columns))
    gabung(silver, "silver", ["sesi", "id_transaksi"])

    # Gold: hitung ulang total LENGKAP hanya untuk kelompok yang berubah
    berubah = silver.select(*KUNCI_GOLD).distinct()
    sukses = F.col("status") == "sukses"
    gold = (spark.table(f"{NS}.silver").join(F.broadcast(berubah), KUNCI_GOLD, "left_semi")
            .groupBy(*KUNCI_GOLD, "nama_menu")
            .agg(F.sum(F.when(sukses, 1).otherwise(0)).alias("sukses"),
                 F.sum(F.when(~sukses, 1).otherwise(0)).alias("gagal"),
                 F.sum(F.when(sukses, F.col("jumlah")).otherwise(0)).alias("unit"),
                 F.sum("pendapatan").alias("pendapatan"))
            .select(spark.table(f"{NS}.gold").columns).persist())
    gabung(gold, "gold", KUNCI_GOLD, perbarui=True)
    kirim_clickhouse(gold)
    print(f"BATCH {batch_id} selesai: {batch.count()} pesan", flush=True)
    for df in (gold, valid, batch):
        df.unpersist()

def kirim_clickhouse(gold):
    url = os.getenv("CLICKHOUSE_URL", "http://clickhouse:8123")
    if not url:
        return
    versi = time.time_ns()
    baris = [json.dumps({**r.asDict(), "versi": versi})
             for r in gold.withColumn("menit", F.unix_timestamp("menit")).collect()]
    if not baris:
        return
    body = "INSERT INTO kantin.penjualan FORMAT JSONEachRow\n" + "\n".join(baris)
    req = urllib.request.Request(url, data=body.encode("utf-8"), headers={
        "X-ClickHouse-User": "labadmin", "X-ClickHouse-Key": os.getenv("CLICKHOUSE_PASSWORD", "clickhouse-lab-only")})
    urllib.request.urlopen(req, timeout=30).read()

def baca_menu(spark, path):
    return (spark.read.option("header", True).csv(path)
            .select("kode_menu", "nama_menu", F.col("harga_satuan").cast("long").alias("harga_satuan")))

def main():
    spark = SparkSession.builder.appName("Pipeline Kantin").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    buat_tabel(spark)
    menu = baca_menu(spark, "/home/iceberg/lab/data/menu.csv")
    kafka = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", "kafka:9092")
             .option("subscribe", os.getenv("TOPIC", "kantin_uji"))
             .option("startingOffsets", "earliest").load())
    pesan = kafka.select(F.col("topic").alias("topik"), F.col("partition").alias("partisi"),
                         F.col("offset").alias("posisi"), F.col("timestamp").alias("waktu_kafka"),
                         F.col("value").cast("string").alias("pesan"))
    (pesan.writeStream.foreachBatch(lambda df, i: proses(df, i, menu))
     .option("checkpointLocation", "/home/iceberg/lab/checkpoints/kantin")
     .trigger(processingTime="10 seconds").start().awaitTermination())

if __name__ == "__main__":
    main()
