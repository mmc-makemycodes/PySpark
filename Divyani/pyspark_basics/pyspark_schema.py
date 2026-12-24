import os
import sys
from pyspark.sql.functions import col

#python_path = os.path.abspath("venv/Scripts/python.exe")
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DecimalType
)

from pyspark.sql import SparkSession
student_schema = StructType([
    StructField("StudentId",IntegerType(),False),
    StructField("Name",StringType(),True),
    StructField("Department",StringType(),True),
    StructField("Subject",StringType(),True)
])

spark = SparkSession.builder\
        .appName("StudentSchema")\
        .getOrCreate()


data = [
    (101,"Divyani","IT","ADA"),
    (102,"Raj","Mechanical","BME"),
    (103,"Jagrati","Civil","BCE")
]

df = spark.createDataFrame(
    data,
    schema = student_schema
)

df.show()

df.printSchema()

spark.stop()