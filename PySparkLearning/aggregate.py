
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum, avg, min, max, count, countDistinct
)
from pyspark.sql.functions import col, trim, upper, when, expr
# ==========================================
# 1. CREATE SPARK SESSION
# ==========================================

spark = SparkSession.builder \
    .appName("Lesson5_PySparkAggregations") \
    .master("local[*]") \
    .getOrCreate()

print("Spark Started Successfully!")
print("Spark Version:", spark.version)


# ==========================================
# 2. READ EMPLOYEE CSV
# ==========================================

csvpath = r"C:\DataEngineering\employee1.csv"

df = spark.read.csv(
    csvpath,
    header=True,
    inferSchema=True
)

print("\nORIGINAL EMPLOYEE DATA")
df.show()


df = df.withColumn(
    "Salary",
    when(
        col("Salary").isNull() |
        (upper(trim(col("Salary"))) == "NULL") |
        (trim(col("Salary")) == ""),
        None
    ).otherwise(col("Salary"))
)

# Safely convert Salary into a numeric column
df = df.withColumn(
    "Salary",
    expr("try_cast(Salary AS DOUBLE)")
)

# Replace NULL or invalid Salary values with 0
df = df.withColumn(
    "Salary",
    when(col("Salary").isNull(), 0).otherwise(col("Salary"))
)
# ==========================================
# 3. TOTAL EMPLOYEE COUNT
# ==========================================

print("\n1. TOTAL EMPLOYEES")

print("Total Employees:", df.count())


# ==========================================
# 4. TOTAL SALARY
# ==========================================

print("\n2. TOTAL SALARY")

df.select(
    sum("Salary").alias("TotalSalary")
).show()


# ==========================================
# 5. AVERAGE SALARY
# ==========================================

print("\n3. AVERAGE SALARY")

df.select(
    avg("Salary").alias("AverageSalary")
).show()


# ==========================================
# 6. MINIMUM SALARY
# ==========================================

print("\n4. MINIMUM SALARY")

df.select(
    min("Salary").alias("MinimumSalary")
).show()


# ==========================================
# 7. MAXIMUM SALARY
# ==========================================

print("\n5. MAXIMUM SALARY")

df.select(
    max("Salary").alias("MaximumSalary")
).show()


# ==========================================
# 8. DEPARTMENT-WISE TOTAL SALARY
# ==========================================

print("\n6. DEPARTMENT-WISE TOTAL SALARY")

df.groupBy("Department").agg(
    sum("Salary").alias("TotalSalary")
).show()


# ==========================================
# 9. DEPARTMENT-WISE AGGREGATIONS
# ==========================================

print("\n7. DEPARTMENT-WISE SALARY ANALYSIS")

df.groupBy("Department").agg(
    sum("Salary").alias("TotalSalary"),
    avg("Salary").alias("AverageSalary"),
    min("Salary").alias("MinimumSalary"),
    max("Salary").alias("MaximumSalary"),
    count("ID").alias("TotalEmployees")
).show()


# ==========================================
# 10. DEPARTMENT AND CITY AGGREGATION
# ==========================================

print("\n8. DEPARTMENT AND CITY WISE ANALYSIS")

df.groupBy("Department", "City").agg(
    sum("Salary").alias("TotalSalary"),
    count("ID").alias("EmployeeCount")
).show()


# ==========================================
# 11. UNIQUE CITIES
# ==========================================

print("\n9. UNIQUE CITIES")

df.select(
    countDistinct("City").alias("UniqueCities")
).show()


# ==========================================
# 12. UNIQUE DEPARTMENTS
# ==========================================

print("\n10. UNIQUE DEPARTMENTS")

df.select(
    countDistinct("Department").alias("UniqueDepartments")
).show()


# ==========================================
# 13. FINAL RESULT
# ==========================================

print("\nAGGREGATION OPERATIONS COMPLETED!")

# ==========================================
# 14. STOP SPARK SESSION
# ==========================================

spark.stop()

print("Spark Session Stopped Successfully!")
