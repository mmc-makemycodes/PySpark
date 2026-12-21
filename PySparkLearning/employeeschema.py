import os
from pyspark.sql.functions import col


python_path = os.path.abspath("venv/Scripts/python.exe")

os.environ["PYSPARK_PYTHON"] = python_path
os.environ["PYSPARK_DRIVER_PYTHON"] = python_path
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DecimalType
)
from pyspark.sql import SparkSession
employee_schema = StructType([
    StructField("EmployeeId", IntegerType(), False),
    StructField("Name", StringType(), True),
    StructField("Department", StringType(), True),
    StructField("Salary", StringType(), True)
])



spark = SparkSession.builder \
    .appName("EmployeeSchemaDemo") \
    .getOrCreate()

from decimal import Decimal

data = [
    (1, "Amit", "IT", Decimal("50000.50")),
    (2, "Rahul", "HR", Decimal("40000.00")),
    (3, "Priya", "IT", Decimal("60000.75")),
    (4, "Neha", "Finance", Decimal("45000.25"))
]

df = spark.createDataFrame(
    data,
    schema=employee_schema
)
#change the columntype of Salary column to DecimalType
df = df.withColumn(
    "Salary",
    col("Salary").cast(DecimalType(10, 2))
)
df.show()

df.printSchema()