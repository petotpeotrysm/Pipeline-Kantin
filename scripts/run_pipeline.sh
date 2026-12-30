#!/usr/bin/env bash
set -e
V=$(python3 -c 'import pyspark; print(pyspark.__version__)')
C=spark.sql.catalog.demo
exec spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:$V \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf $C=org.apache.iceberg.spark.SparkCatalog \
  --conf $C.type=rest --conf $C.uri=http://rest:8181 --conf $C.warehouse=s3://warehouse/ \
  --conf $C.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf $C.s3.endpoint=http://minio:9000 --conf $C.s3.path-style-access=true \
  --conf spark.sql.session.timeZone=UTC --conf spark.sql.shuffle.partitions=4 \
  /home/iceberg/lab/scripts/pipeline.py
