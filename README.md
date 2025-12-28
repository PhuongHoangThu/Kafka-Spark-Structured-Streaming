<!-- Run spark-submit -->
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /home/jovyan/app/src/day_1_watermark_window.py
