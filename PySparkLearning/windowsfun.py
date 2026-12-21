
import os

python_path = os.path.abspath("venv/Scripts/python.exe")

os.environ["PYSPARK_PYTHON"] = python_path
os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    row_number,
    rank,
    dense_rank,
    lag,
    lead,
    sum,
    avg,
    max
)
from pyspark.sql.window import Window

# Create Spark Session
spark = SparkSession.builder \
    .appName("PySparkWindowFunctions") \
    .master("local[*]") \
    .getOrCreate()

# Employee Data
employee_data = [
    (1, "Sudheer", "IT", 80000),
    (2, "Amit", "HR", 60000),
    (3, "Rahul", "IT", 75000),
    (4, "Priya", "Finance", 90000),
    (5, "Neha", "HR", 65000),
    (6, "Vikas", "IT", 95000),
    (7, "Ankit", "Finance", 85000),
    (8, "Pooja", "IT", 70000)
]

columns = ["EmpID", "Name", "Department", "Salary"]

df = spark.createDataFrame(employee_data, columns)

print("EMPLOYEE DATA")
df.show()

# Define Window
window_spec = Window.partitionBy(
    "Department"
).orderBy(
    col("Salary").desc()
)

# 1. ROW_NUMBER
print("1. ROW_NUMBER")

df.withColumn(
    "RowNumber",
    row_number().over(window_spec)
).show()

# 2. RANK
print("2. RANK")

df.withColumn(
    "Rank",
    rank().over(window_spec)
).show()

# 3. DENSE_RANK
print("3. DENSE_RANK")

df.withColumn(
    "DenseRank",
    dense_rank().over(window_spec)
).show()

# 4. LAG
print("4. LAG")

df.withColumn(
    "PreviousSalary",
    lag("Salary", 1).over(window_spec)
).show()

# 5. LEAD
print("5. LEAD")

df.withColumn(
    "NextSalary",
    lead("Salary", 1).over(window_spec)
).show()

# 6. RUNNING TOTAL
print("6. RUNNING TOTAL")

running_window = window_spec.rowsBetween(
    Window.unboundedPreceding,
    Window.currentRow
)

df.withColumn(
    "RunningTotal",
    sum("Salary").over(running_window)
).show()

# 7. DEPARTMENT AVERAGE SALARY
print("7. DEPARTMENT AVERAGE")

df.withColumn(
    "DepartmentAverage",
    avg("Salary").over(
        Window.partitionBy("Department")
    )
).show()

# 8. DEPARTMENT MAXIMUM SALARY
print("8. DEPARTMENT MAXIMUM")

df.withColumn(
    "DepartmentMaxSalary",
    max("Salary").over(
        Window.partitionBy("Department")
    )
).show()

spark.stop()
