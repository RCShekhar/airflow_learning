from pyspark.sql import SparkSession, functions as F


def main() -> None:
    spark = SparkSession.builder.appName("airflow-spark-etl").getOrCreate()
    try:
        transactions = spark.range(3).select(
            (F.col("id") + 1).alias("transaction_id"),
            F.when(F.col("id") < 2, "books").otherwise("games").alias("category"),
            F.when(F.col("id") < 2, 10.0).otherwise(30.0).alias("amount"),
        )
        category_totals = transactions.groupBy("category").agg(
            F.sum("amount").alias("total_amount")
        )

        print("ETL output: transaction totals by category")
        category_totals.orderBy("category").show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
