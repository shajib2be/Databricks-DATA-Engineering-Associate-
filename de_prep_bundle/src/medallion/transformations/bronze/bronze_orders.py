# Bronze layer - raw orders ingested from the incoming folder with Auto Loader.
# Streaming table: append-only, incremental ingestion.
from pyspark import pipelines as dp

@dp.table(
    comment="Raw orders as they land in the lesson volume's incoming folder",
)
def bronze_orders():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load("/Volumes/workspace/de_prep/lesson_files/incoming")
    )
