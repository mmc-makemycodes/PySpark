import os

from pyspark.sql.functions import col, lit, when, upper, lower, concat
python_path = os.path.abspath("venv/Scripts/python.exe")

os.environ["PYSPARK_PYTHON"] = python_path
os.environ["PYSPARK_DRIVER_PYTHON"] = python_path
from pyspark.sql import SparkSession


# Step 1: Create Spark Session
spark = SparkSession.builder \
    .appName("EmployeeDataFrame") \
    .master("local[*]") \
    .getOrCreate()

# Step 2: Create employee data
data = [
    (1, "Amit", "IT", 50000),
    (2, "Rahul", "HR", 40000),
    (3, "Priya", "IT", 60000),
    (4, "Neha", "Finance", 55000)
]

# Step 3: Define column names
columns = ["ID", "Name", "Department", "Salary"]

# Step 4: Create DataFrame
df = spark.createDataFrame(data, columns)

# Step 5: Display DataFrame
df.show()
print(df.columns)
print(df.count())
print(df.first())
df.show(2)
df.printSchema()
# Step 6: Stop Spark
csvpath = r"C:\DataEngineering\employee1.csv"

df1 = spark.read.csv(
    csvpath,
    header=True,
    inferSchema=True
)

print("\n1. ORIGINAL DATAFRAME")
df1.show()

print("\nDATAFRAME SCHEMA")
df1.printSchema()


# =====================================================
# 3. SELECT - SELECT SPECIFIC COLUMNS
# =====================================================

print("\n2. SELECT - NAME AND SALARY")

df1.select("Name", "Salary").show()


# =====================================================
# 4. FILTER - FILTER RECORDS
# =====================================================

print("\n3. FILTER - SALARY GREATER THAN 100000")

df1.filter(col("Salary") > 100000).show()


# =====================================================
# 5. WHERE - FILTER RECORDS
# =====================================================

print("\n4. WHERE - SALARY LESS THAN 100000")

df1.where(col("Salary") < 100000).show()


# =====================================================
# 6. WITHCOLUMN - ADD NEW COLUMN
# =====================================================

print("\n5. WITHCOLUMN - ADD BONUS")

df1 = df1.withColumn(
    "Bonus",
    col("Salary") * 0.10
)

df1.show()


# =====================================================
# 7. WITHCOLUMN - SALARY AFTER 20% HIKE
# =====================================================

print("\n6. SALARY AFTER 20% HIKE")

df1 = df1.withColumn(
    "SalaryAfterHike",
    col("Salary") * 1.20
)

df1.show()


# =====================================================
# 8. WITHCOLUMNRENAMED - RENAME COLUMN
# =====================================================

print("\n7. RENAME NAME TO EMPLOYEENAME")

df1 = df1.withColumnRenamed(
    "Name",
    "EmployeeName"
)

df1.show()


# =====================================================
# 9. DROP - REMOVE COLUMN
# =====================================================

print("\n8. DROP - REMOVE BONUS COLUMN")

df1 = df1.drop("Bonus")

df1.show()


# =====================================================
# 10. DISTINCT - REMOVE DUPLICATE ROWS
# =====================================================

print("\n9. DISTINCT - UNIQUE RECORDS")

df1.distinct().show()


# =====================================================
# 11. ORDERBY - ASCENDING SORT
# =====================================================

print("\n10. ORDERBY - SALARY ASCENDING")

df1.orderBy(col("Salary").asc()).show()


# =====================================================
# 12. ORDERBY - DESCENDING SORT
# =====================================================

print("\n11. ORDERBY - SALARY DESCENDING")

df1.orderBy(col("Salary").desc()).show()


# =====================================================
# 13. WHEN - CONDITIONAL COLUMN
# =====================================================

print("\n12. WHEN - SALARY CATEGORY")

df1 = df1.withColumn(
    "SalaryCategory",
    when(col("Salary") >= 100000, "High Salary")
    .otherwise("Normal Salary")
)

df1.show()


# =====================================================
# 14. LIT - ADD CONSTANT COLUMN
# =====================================================

print("\n13. LIT - ADD COMPANY NAME")

df1 = df1.withColumn(
    "CompanyName",
    lit("MakeMyCodes")
)

df1.show()


# =====================================================
# 15. UPPER - CONVERT NAME TO UPPERCASE
# =====================================================

print("\n14. UPPER - EMPLOYEE NAME")

df1 = df1.withColumn(
    "EmployeeNameUpper",
    upper(col("EmployeeName"))
)

df1.show()


# =====================================================
# 16. LOWER - CONVERT NAME TO LOWERCASE
# =====================================================

print("\n15. LOWER - EMPLOYEE NAME")

df1 = df1.withColumn(
    "EmployeeNameLower",
    lower(col("EmployeeName"))
)

df1.show()


# =====================================================
# 17. CONCAT - COMBINE TWO COLUMNS
# =====================================================

print("\n16. CONCAT - EMPLOYEE DETAILS")

df1 = df1.withColumn(
    "EmployeeDetails",
    concat(
        col("EmployeeName"),
        lit(" - "),
        col("Salary").cast("string")
    )
)

df1.show(truncate=False)


# =====================================================
# 18. COUNT - TOTAL RECORDS
# =====================================================

print("\n17. TOTAL EMPLOYEE COUNT")

print("Total Employees:", df1.count())


# =====================================================
# 19. FINAL DATAFRAME
# =====================================================

print("\n18. FINAL DATAFRAME")

df1.show(truncate=False)

print("\nFINAL SCHEMA")
df1.printSchema()


# =====================================================
# 20. STOP SPARK SESSION
# =====================================================

spark.stop()

print("\nPySpark Program Completed Successfully!")

