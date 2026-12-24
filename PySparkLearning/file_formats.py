""" import os
from pyspark.sql.functions import col
from pyspark.sql import SparkSession

python_path = os.path.abspath("venv/Scripts/python.exe")

os.environ["PYSPARK_PYTHON"] = python_path
os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

spark = SparkSession.builder \
    .appName("EmployeeSchemaDemo") \
    .getOrCreate()

df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .option("nullValue", "Null") \
    .csv("employee1.csv")

df.show()
df.printSchema() """


import os

python_path = os.path.abspath("venv/Scripts/python.exe")

os.environ["PYSPARK_PYTHON"] = python_path
os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

# Hadoop configuration
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["hadoop.home.dir"] = r"C:\hadoop"

os.environ["PATH"] = (
    os.environ["HADOOP_HOME"] + r"\bin;" +
    os.environ["PATH"]
)

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# 1. Create Spark Session
spark = SparkSession.builder \
    .appName("PySparkFileFormatsLesson") \
    .master("local[*]") \
    .getOrCreate()


#display the hadoop version
print(
    "Hadoop Version:",
    spark.sparkContext._jvm.org.apache.hadoop.util.VersionInfo.getVersion()
)

# 2. Read Employee CSV
csv_path = os.path.abspath("employee1.csv")

df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .option("nullValue", "Null") \
    .csv(csv_path)

print("ORIGINAL EMPLOYEE DATA")
df.show()
df.printSchema()

# 3. CSV - Write and Read
print("CSV FILE FORMAT")

df.write \
    .mode("overwrite") \
    .option("header", True) \
    .csv("output/csv")

csv_df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv("output/csv")

csv_df.show()

# 4. JSON - Write and Read
print("JSON FILE FORMAT")

df.write \
    .mode("overwrite") \
    .json("output/json")

json_df = spark.read.json("output/json")

json_df.show()

# 5. PARQUET - Write and Read
print("PARQUET FILE FORMAT")

df.write \
    .mode("overwrite") \
    .parquet("output/parquet")

parquet_df = spark.read.parquet("output/parquet")

parquet_df.show()

# Read only selected columns from Parquet
print("PARQUET SELECTED COLUMNS")

parquet_df.select(
    "Name",
    "Salary"
).show()

# 6. ORC - Write and Read
print("ORC FILE FORMAT")

df.write \
    .mode("overwrite") \
    .orc("output/orc")

orc_df = spark.read.orc("output/orc")

orc_df.show()

# 7. PARTITIONING
print("PARTITIONED PARQUET DATA")

df.write \
    .mode("overwrite") \
    .partitionBy("Department") \
    .parquet("output/partitioned_parquet")

partitioned_df = spark.read.parquet(
    "output/partitioned_parquet"
)

partitioned_df.show()

# 8. FILTER DATA FROM PARQUET
print("FILTER FROM PARQUET")

parquet_df.filter(
    col("Salary") > 80000
).show()

# 9. COMPRESSION EXAMPLE
print("CSV WITH GZIP COMPRESSION")

df.write \
    .mode("overwrite") \
    .option("header", True) \
    .option("compression", "gzip") \
    .csv("output/csv_gzip")

print("All file format operations completed!")

spark.stop()
