
import os

python_path = os.path.abspath("venv/Scripts/python.exe")

os.environ["PYSPARK_PYTHON"] = python_path
os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

from pyspark.sql import SparkSession

# Create Spark Session
spark = SparkSession.builder \
    .appName("PySparkJoinsLesson") \
    .master("local[*]") \
    .getOrCreate()

# Employee Data
employee_data = [
    (1, "Sudheer", 101, 80000),
    (2, "Amit", 102, 60000),
    (3, "Rahul", 101, 75000),
    (4, "Priya", 103, 90000),
    (5, "Neha", 104, 65000)
]

employee_columns = ["EmpID", "Name", "DeptID", "Salary"]

employee_df = spark.createDataFrame(
    employee_data,
    employee_columns
)

# Department Data
department_data = [
    (101, "IT"),
    (102, "HR"),
    (103, "Finance"),
    (105, "Marketing")
]

department_columns = ["DeptID", "DeptName"]

department_df = spark.createDataFrame(
    department_data,
    department_columns
)

print("EMPLOYEE DATA")
employee_df.show()

print("DEPARTMENT DATA")
department_df.show()

# 1. INNER JOIN
print("1. INNER JOIN")

employee_df.join(
    department_df,
    employee_df.DeptID == department_df.DeptID,
    "inner"
).select(
    employee_df.EmpID,
    employee_df.Name,
    department_df.DeptName,
    employee_df.Salary
).show()

# 2. LEFT JOIN
print("2. LEFT JOIN")

employee_df.join(
    department_df,
    employee_df.DeptID == department_df.DeptID,
    "left"
).select(
    employee_df.EmpID,
    employee_df.Name,
    department_df.DeptName
).show()

# 3. RIGHT JOIN
print("3. RIGHT JOIN")

employee_df.join(
    department_df,
    employee_df.DeptID == department_df.DeptID,
    "right"
).select(
    employee_df.Name,
    department_df.DeptID,
    department_df.DeptName
).show()

# 4. FULL OUTER JOIN
print("4. FULL OUTER JOIN")

employee_df.join(
    department_df,
    employee_df.DeptID == department_df.DeptID,
    "full"
).select(
    employee_df.Name,
    department_df.DeptName,
    employee_df.DeptID
).show()

# 5. LEFT SEMI JOIN
print("5. LEFT SEMI JOIN")

employee_df.join(
    department_df,
    employee_df.DeptID == department_df.DeptID,
    "left_semi"
).show()

# 6. LEFT ANTI JOIN
print("6. LEFT ANTI JOIN")

employee_df.join(
    department_df,
    employee_df.DeptID == department_df.DeptID,
    "left_anti"
).show()

# 7. UNION
print("7. UNION")

employee_df.union(employee_df).show()

# 8. UNION BY NAME
print("8. UNION BY NAME")

employee_df.unionByName(
    employee_df
).show()

spark.stop()
