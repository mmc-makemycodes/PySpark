import os 
import sys
from pyspark.sql import SparkSession


os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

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

spark = SparkSession.builder \
    .appName("PySparkWindowFunctions") \
    .master("local[*]") \
    .getOrCreate()
    
student_data = [
    (1, "Sudheer", "IT",20000),
    (2, "Amit", "HR",10000),
    (3, "Rahul", "IT",15000),
    (4, "Priya", "Finance",12300),
    (5, "Neha", "HR",21000),
    (6, "Vikas", "IT",25000),
    (7, "Ankit", "Finance",13000),
    (8, "Pooja", "IT",14500)
]   

column = ["ID","Name","Department","Fees"]
 
df = spark.createDataFrame(student_data,column)

print(student_data)
df.show()




window_spec = Window.partitionBy("Department").orderBy(col("Fees").desc())

# 1. ROW_NUMBER
print("1. ROW_NUMBER")
df.withColumn(
    "Row_Number",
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
    "Dense_Rank",
    dense_rank().over(window_spec)
).show()

# 4. LAG
print("4. LAG")
df.withColumn(
    "Previous_Fees",
    lag("Fees", 1).over(window_spec)
).show()

# 5. LEAD
print("5. LEAD")
df.withColumn(
    "Next_Fees",
    lead("Fees", 1).over(window_spec)
).show()

# 6. SUM (Running Total)
print("6. RUNNING SUM")
running_window = window_spec.rowsBetween(
    Window.unboundedPreceding,
    Window.currentRow
)

df.withColumn(
    "Running_Total",
    sum("Fees").over(running_window)
).show()

# 7. AVG
print("7. AVERAGE")
df.withColumn(
    "Average_Fees",
    avg("Fees").over(Window.partitionBy("Department"))
).show()

# 8. MAX
print("8. MAXIMUM FEES")
df.withColumn(
    "Maximum_Fees",
    max("Fees").over(Window.partitionBy("Department"))
).show()

spark.stop()
