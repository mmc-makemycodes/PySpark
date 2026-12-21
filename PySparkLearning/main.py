
import os

python_path = os.path.abspath("venv/Scripts/python.exe")

os.environ["PYSPARK_PYTHON"] = python_path
os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

from pyspark.sql import SparkSession

""" # Create Spark Session
spark = SparkSession.builder \
    .appName("MyFirstPySparkProject") \
    .master("local[*]") \
    .getOrCreate()

print("PySpark Started Successfully!")

print("Spark Version:", spark.version)

# Stop Spark
spark.stop() """
#####----------------------------------------------------------
""" # Create Spark Session
spark = SparkSession.builder \
    .appName("MyFirstPySparkProject") \
    .master("local[*]") \
    .getOrCreate()

# Display application information
print("Application Name:", spark.sparkContext.appName)

print("Spark Version:", spark.version)

print("Master:", spark.sparkContext.master)

print("PySpark is running successfully!")

# Stop Spark
spark.stop() """
###########----------------------------------------------------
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
df.printSchema()
# Step 5: Display DataFrame
df.show()

# Step 6: Stop Spark

#employee.csv
csvpath = r"C:\DataEngineering\employee.csv"

print("File path:", csvpath)
print("File exists:", os.path.exists(csvpath))
print("Is file:", os.path.isfile(csvpath))

if os.path.isfile(csvpath):

    print("Reading employee.csv...")

    df1 = spark.read.csv(
        csvpath,
        header=True,
        inferSchema=True
    )

    df1.show()
    df1.printSchema()

    print("Total records:", df1.count())

else:
    print("File not found. Please verify the path.") 

""" folder = r"C:\DataEngineering"

print("Folder exists:", os.path.isdir(folder))

print("\nFiles inside DataEngineering:")

if os.path.isdir(folder):
    for file in os.listdir(folder):
        full_path = os.path.join(folder, file)

        print("Actual name:", repr(file))
        print("Full path:", full_path)
        print("Is file:", os.path.isfile(full_path))
        print("---------------------------") """

spark.stop()

