
import os

python_path = os.path.abspath("venv/Scripts/python.exe")

os.environ["PYSPARK_PYTHON"] = python_path
os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Create Spark Session
spark = SparkSession.builder \
    .appName("PySparkSQLLesson") \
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

# Create Temporary SQL View
df.createOrReplaceTempView("employees")

# 1. SELECT ALL RECORDS
print("1. SELECT ALL")

spark.sql("""
    SELECT *
    FROM employees
""").show()

# 2. SELECT SPECIFIC COLUMNS
print("2. SELECT SPECIFIC COLUMNS")

spark.sql("""
    SELECT Name, Salary
    FROM employees
""").show()

# 3. WHERE CONDITION
print("3. WHERE CONDITION")

spark.sql("""
    SELECT *
    FROM employees
    WHERE Salary > 80000
""").show()

# 4. ORDER BY
print("4. ORDER BY")

spark.sql("""
    SELECT *
    FROM employees
    ORDER BY Salary DESC
""").show()

# 5. GROUP BY
print("5. GROUP BY")

spark.sql("""
    SELECT
        Department,
        COUNT(*) AS EmployeeCount,
        SUM(Salary) AS TotalSalary,
        AVG(Salary) AS AverageSalary
    FROM employees
    GROUP BY Department
""").show()

# 6. HAVING
print("6. HAVING")

spark.sql("""
    SELECT
        Department,
        SUM(Salary) AS TotalSalary
    FROM employees
    GROUP BY Department
    HAVING SUM(Salary) > 150000
""").show()

# 7. DISTINCT
print("7. DISTINCT")

spark.sql("""
    SELECT DISTINCT Department
    FROM employees
""").show()

# 8. CASE WHEN
print("8. CASE WHEN")

spark.sql("""
    SELECT
        Name,
        Salary,
        CASE
            WHEN Salary >= 90000 THEN 'High'
            WHEN Salary >= 70000 THEN 'Medium'
            ELSE 'Low'
        END AS SalaryCategory
    FROM employees
""").show()

# 9. SUBQUERY
print("9. SUBQUERY")

spark.sql("""
    SELECT *
    FROM employees
    WHERE Salary > (
        SELECT AVG(Salary)
        FROM employees
    )
""").show()

# 10. CREATE A SECOND VIEW
department_data = [
    (101, "IT"),
    (102, "HR"),
    (103, "Finance")
]

department_df = spark.createDataFrame(
    department_data,
    ["DeptID", "DeptName"]
)

department_df.createOrReplaceTempView("departments")

# 11. SQL JOIN
print("11. SQL JOIN")

spark.sql("""
    SELECT
        e.Name,
        d.DeptName,
        e.Salary
    FROM employees e
    INNER JOIN departments d
        ON e.Department = d.DeptName
""").show()

# 12. SQL WINDOW FUNCTION
print("12. SQL WINDOW FUNCTION")

spark.sql("""
    SELECT
        Name,
        Department,
        Salary,
        RANK() OVER (
            PARTITION BY Department
            ORDER BY Salary DESC
        ) AS SalaryRank
    FROM employees
""").show()

spark.stop()
