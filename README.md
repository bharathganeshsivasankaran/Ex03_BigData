# Ex03_BigData

### AIM:
To perform data analysis using PySpark on numeric, age-based, and product sales datasets including categorization, aggregation, UDF operations, and RDD transformations.

### PROCEDURE:

Create a Spark session.

Load CSV datasets into DataFrames.

Perform filtering, aggregation, UDF operations, and RDD actions on number data.

Categorize age data and compute counts, oldest, and youngest.

Compute revenue, best-selling product, category, and low-sales products from sales data.

Display the results using show().

### PROGRAM:
```
Name : Bharathganesh S
Reg No : 212222230022
```
```py
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import BooleanType

spark = SparkSession.builder.appName("Unit2Labs").getOrCreate()

```
#### 1 - NUMBER ANALYSIS 
```py

nums = spark.read.option("header", True)\
                 .option("inferSchema", True)\
                 .csv("data/numbers.csv")

# 1. Even and Odd Numbers
even = nums.filter((F.col("Value") % 2) == 0)
odd  = nums.filter((F.col("Value") % 2) != 0)

print("EVEN NUMBERS:")
even.show()

print("ODD NUMBERS:")
odd.show()

# 2. Statistics (max, min, sum, avg)
stats = nums.agg(
    F.max("Value").alias("max_val"),
    F.min("Value").alias("min_val"),
    F.sum("Value").alias("sum_val"),
    F.round(F.avg("Value"), 2).alias("avg_val")
)
print("STATISTICS:")
stats.show()

# 3. Prime Number UDF
def is_prime(n):
    if n is None or n < 2:
        return False
    if n == 2:
        return True
    if n % 2 == 0:
        return False
    i = 3
    while i * i <= n:
        if n % i == 0:
            return False
        i += 2
    return True

is_prime_udf = F.udf(is_prime, BooleanType())

primes = nums.filter(is_prime_udf(F.col("Value")))
print("PRIME NUMBERS:")
primes.show()

# 4. RDD Operations
rdd = nums.rdd.map(lambda row: row["Value"])
total_sum = rdd.reduce(lambda a, b: a + b)
even_count = rdd.filter(lambda x: x % 2 == 0).count()

print("RDD RESULT: sum =", total_sum, ", even_count =", even_count)

```
####  2 LOGICAL ANALYSIS ON AGE DATA 

```py
people = spark.read.option("header", True)\
                   .option("inferSchema", True)\
                   .csv("data/people.csv")

# 1. Categorize based on age
people_cat = people.withColumn(
    "Category",
    F.when(F.col("Age") < 18, "Minor")
     .when((F.col("Age") >= 18) & (F.col("Age") <= 59), "Adult")
     .otherwise("Senior")
)

print("AGE CATEGORY:")
people_cat.show()

# 2. Count number of people in each category
print("COUNT PER CATEGORY:")
people_cat.groupBy("Category").count().show()

# 3. Oldest and Youngest Persons
oldest = people.orderBy(F.desc("Age")).limit(1)
youngest = people.orderBy(F.asc("Age")).limit(1)

print("OLDEST PERSON:")
oldest.show()

print("YOUNGEST PERSON:")
youngest.show()


```
#### 3 - PRODUCT SALES ANALYSIS
```py
sales = spark.read.option("header", True)\
                  .option("inferSchema", True)\
                  .csv("data/sales.csv")

# 1. Revenue per product
sales_with_rev = sales.withColumn("Revenue", F.col("Quantity") * F.col("Price"))

rev_per_product = sales_with_rev.groupBy("Product", "Category")\
    .agg(
        F.sum("Revenue").alias("total_revenue"),
        F.sum("Quantity").alias("total_qty")
    )

print("REVENUE PER PRODUCT:")
rev_per_product.orderBy(F.desc("total_revenue")).show()

# 2. Best-selling product (by quantity)
print("BEST SELLING PRODUCT:")
best_product = rev_per_product.orderBy(F.desc("total_qty")).limit(1)
best_product.show()

# Best-selling category
print("BEST CATEGORY:")
best_category = sales.groupBy("Category")\
    .agg(F.sum("Quantity").alias("category_qty"))\
    .orderBy(F.desc("category_qty")).limit(1)
best_category.show()

# 3. Products with sales below 100 units
print("LOW SALES PRODUCTS (<100 units):")
low_sales_products = rev_per_product.filter(F.col("total_qty") < 100)
low_sales_products.show()

```
### OUTPUT:
#### 1-NUMBER ANALYSIS

<img width="1106" height="586" alt="image" src="https://github.com/user-attachments/assets/6d80a469-fddd-46db-b73e-fa893884ce19" />

#### 2 LOGICAL ANALYSIS ON AGE DATA 

<img width="1285" height="559" alt="image" src="https://github.com/user-attachments/assets/6d74e2af-6ef8-4179-90c0-eb8558814505" />

#### 3 - PRODUCT SALES ANALYSIS

<img width="1040" height="555" alt="image" src="https://github.com/user-attachments/assets/59f89537-281c-46b5-9902-096265d60b17" />

### RESULT:

The program successfully performed.
