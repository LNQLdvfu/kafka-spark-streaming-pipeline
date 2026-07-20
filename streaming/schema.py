from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType

transaction_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("user_id", IntegerType(), False),
    StructField("amount", DoubleType(), False),
    StructField("region", StringType(), False),
    StructField("timestamp", TimestampType(), False),
])