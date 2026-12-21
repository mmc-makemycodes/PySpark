

from pyspark.sql.functions import col, when, trim
import os
  
from pyspark.sql.functions import col, lit, when, upper, lower, concat
python_path = os.path.abspath("venv/Scripts/python.exe")

os.environ["PYSPARK_PYTHON"] = python_path
os.environ["PYSPARK_DRIVER_PYTHON"] = python_path
from pyspark.sql import SparkSession
# ==========================================
# 1. CREATE SPARK SESSION
# ==========================================

spark = SparkSession.builder \
    .appName("Lesson4_DataCleaning") \
    .master("local[*]") \
    .getOrCreate()

# ==========================================
# 2. READ EMPLOYEE CSV
# ==========================================

csvpath = r"C:\DataEngineering\employee1.csv"

df = spark.read.csv(
    csvpath,
    header=True,
    inferSchema=True
)

print("ORIGINAL EMPLOYEE DATA")
df.show()

# ==========================================
# 3. ADD SAMPLE NULL AND DUPLICATE RECORDS
# ==========================================

sample_data = [
    (16, None, "IT", 70000, "Indore"),
    (17, "Ramesh", None, 80000, "Bhopal"),
    (18, "Suresh", "HR", None, "Pune"),
    (19, "Kavita", "Information Technology", 90000, "Delhi"),
    (1, "Sudheer", "IT", 526300, "Indore")
]

extra_df = spark.createDataFrame(
    sample_data,
    schema=df.schema
)

df = df.unionByName(extra_df)

print("DATA WITH NULL AND DUPLICATE RECORDS")
df.show()

# ==========================================
# 4. FIND NULL VALUES
# ==========================================

print("EMPLOYEES WITH NULL NAME")

df.filter(col("Name").isNull()).show()

# ==========================================
# 5. FIND NON-NULL VALUES
# ==========================================

print("EMPLOYEES WITH NON-NULL NAME")

df.filter(col("Name").isNotNull()).show()

# ==========================================
# 6. DROP NULL RECORDS
# ==========================================

print("REMOVE RECORDS CONTAINING NULL VALUES")

df.dropna().show()

# ==========================================
# 7. DROP NULL BASED ON SPECIFIC COLUMN
# ==========================================

print("REMOVE RECORDS WHERE NAME IS NULL")

df.dropna(subset=["Name"]).show()

# ==========================================
# 8. FILL NULL VALUES
# ==========================================

print("REPLACE NULL VALUES")

df_filled = df.fillna({
    "Name": "Unknown",
    "Department": "Unknown",
    "Salary": 0,
    "City": "Unknown"
})

df_filled.show()

# ==========================================
# 9. REMOVE DUPLICATE RECORDS
# ==========================================

print("REMOVE COMPLETE DUPLICATE RECORDS")

df_unique = df.dropDuplicates()

df_unique.show()

# ==========================================
# 10. REMOVE DUPLICATES BASED ON ID
# ==========================================

print("REMOVE DUPLICATES BASED ON ID")

df_unique_id = df.dropDuplicates(["ID"])

df_unique_id.show()

# ==========================================
# 11. REPLACE INCORRECT VALUES
# ==========================================

print("REPLACE DEPARTMENT VALUE")

df_cleaned = df_filled.replace(
    "Information Technology",
    "IT",
    subset=["Department"]
)

df_cleaned.show()

# ==========================================
# 12. REMOVE EXTRA SPACES
# ==========================================

print("TRIM DEPARTMENT VALUES")

df_cleaned = df_cleaned.withColumn(
    "Department",
    trim(col("Department"))
)

df_cleaned.show()


df = df.withColumn(
    "Salary",
    when(
        upper(trim(col("Salary").cast("string"))) == "NULL",
        None
    ).otherwise(col("Salary").cast("long"))
)
# ==========================================
# 13. CONDITIONAL NULL HANDLING
# ==========================================

print("REPLACE NULL SALARY USING WHEN")

print("REPLACE NULL SALARY USING WHEN")

df_cleaned = df.withColumn(
    "Salary",
    when(col("Salary").isNull(), 0)
    .otherwise(col("Salary"))
)

df_cleaned.show()

# ==========================================
# 14. FINAL CLEAN DATA
# ==========================================

print("FINAL CLEANED DATA")

df_final = df_filled \
    .dropDuplicates(["ID"]) \
    .replace(
        "Information Technology",
        "IT",
        subset=["Department"]
    )

df_final = df_final.withColumn(
    "Department",
    trim(col("Department"))
)

df_final.show(truncate=False)

print("Final Record Count:", df_final.count())

# ==========================================
# 15. STOP SPARK SESSION
# ==========================================

spark.stop()

print("Data Cleaning Completed Successfully!")
