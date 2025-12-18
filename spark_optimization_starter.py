"""
Spark Performance Optimization Lab - Starter Code
Topic: Implementing Caching and Partitioning for Performance Optimization

Student Name: _______________
Date: _______________

Instructions:
- Complete all TODO sections
- Test your code after each activity
- Monitor Spark UI at localhost:4040
- Document your performance improvements
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as _sum, avg, year, month, dayofmonth
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, DateType
import time
import random
from datetime import datetime, timedelta

# ============================================================================
# ACTIVITY 1: Baseline Performance Analysis
# ============================================================================

def create_spark_session():
    """
    TODO: Create and configure a Spark session
    - Set app name to "Spark Optimization Lab"
    - Configure for local mode with all available cores
    - Set shuffle partitions to 8
    """
    # TODO: Implement Spark session creation
    spark = None  # Replace with your implementation
    
    return spark


def generate_sample_data(spark, num_customers=10000, num_transactions=50000, num_products=500):
    """
    Generate sample e-commerce data for the lab
    This function is provided - no need to modify
    """
    print("Generating sample data...")
    
    # Generate customers data
    countries = ['USA', 'UK', 'CANADA', 'GERMANY', 'FRANCE', 'JAPAN', 'AUSTRALIA']
    customers_data = [
        (i, f"Customer_{i}", f"customer{i}@email.com", random.choice(countries))
        for i in range(1, num_customers + 1)
    ]
    customers_df = spark.createDataFrame(
        customers_data,
        ["customer_id", "customer_name", "email", "country"]
    )
    
    # Generate products data
    categories = ['Electronics', 'Clothing', 'Books', 'Home', 'Sports', 'Toys']
    products_data = [
        (i, f"Product_{i}", random.choice(categories))
        for i in range(1, num_products + 1)
    ]
    products_df = spark.createDataFrame(
        products_data,
        ["product_id", "product_name", "category"]
    )
    
    # Generate transactions data
    start_date = datetime(2023, 1, 1)
    transactions_data = []
    for i in range(1, num_transactions + 1):
        customer_id = random.randint(1, num_customers)
        product_id = random.randint(1, num_products)
        amount = round(random.uniform(10, 500), 2)
        transaction_date = start_date + timedelta(days=random.randint(0, 365))
        transactions_data.append((i, customer_id, product_id, amount, transaction_date))
    
    transactions_df = spark.createDataFrame(
        transactions_data,
        ["transaction_id", "customer_id", "product_id", "amount", "transaction_date"]
    )
    
    print(f"Generated {customers_df.count()} customers")
    print(f"Generated {products_df.count()} products")
    print(f"Generated {transactions_df.count()} transactions")
    
    return customers_df, products_df, transactions_df


def baseline_analysis(customers_df, products_df, transactions_df):
    """
    TODO: Perform baseline analysis WITHOUT optimization
    
    Tasks:
    1. Join transactions with customers
    2. Join the result with products
    3. Perform multiple aggregations on the joined data:
       - Count total transactions
       - Calculate total revenue
       - Find average transaction amount
       - Count transactions by country
       - Calculate revenue by category
    
    Note: This function will be slow because it recomputes the joined data multiple times
    """
    print("\n" + "="*60)
    print("ACTIVITY 1: BASELINE PERFORMANCE ANALYSIS")
    print("="*60)
    
    start_time = time.time()
    
    # TODO: Join transactions with customers
    # Hint: Use transactions_df.join(customers_df, "customer_id")
    transactions_with_customers = None  # Replace with your implementation
    
    # TODO: Join with products
    # Hint: Use .join(products_df, "product_id")
    full_data = None  # Replace with your implementation
    
    # TODO: Perform aggregations (each will trigger recomputation)
    print("\nPerforming multiple aggregations on the same data...")
    
    # Aggregation 1: Total transactions
    total_transactions = None  # TODO: Implement using .count()
    print(f"Total Transactions: {total_transactions}")
    
    # Aggregation 2: Total revenue
    total_revenue = None  # TODO: Implement using .agg(_sum("amount"))
    print(f"Total Revenue: ${total_revenue}")
    
    # Aggregation 3: Average transaction amount
    avg_amount = None  # TODO: Implement using .agg(avg("amount"))
    print(f"Average Transaction: ${avg_amount}")
    
    # Aggregation 4: Transactions by country
    # TODO: Implement groupBy("country").count()
    country_stats = None
    print("\nTransactions by Country:")
    # TODO: Show the results
    
    # Aggregation 5: Revenue by category
    # TODO: Implement groupBy("category").agg(_sum("amount"))
    category_revenue = None
    print("\nRevenue by Category:")
    # TODO: Show the results
    
    end_time = time.time()
    execution_time = end_time - start_time
    
    print(f"\n⏱️  Baseline Execution Time: {execution_time:.2f} seconds")
    print("="*60)
    
    return full_data, execution_time


# ============================================================================
# ACTIVITY 2: Implement Intelligent Caching
# ============================================================================

def optimized_with_caching(customers_df, products_df, transactions_df):
    """
    TODO: Implement the same analysis with CACHING optimization
    
    Tasks:
    1. Perform the same joins as baseline
    2. CACHE the joined DataFrame before using it multiple times
    3. Trigger the cache with an action
    4. Perform the same aggregations
    5. Compare execution time with baseline
    """
    print("\n" + "="*60)
    print("ACTIVITY 2: OPTIMIZED WITH CACHING")
    print("="*60)
    
    start_time = time.time()
    
    # TODO: Perform the same joins
    transactions_with_customers = None  # TODO: Implement
    full_data = None  # TODO: Implement
    
    # TODO: Apply caching to the full_data DataFrame
    # Hint: Use .cache() method
    # TODO: Add your caching implementation here
    
    # TODO: Trigger the cache with an action (e.g., .count())
    print("Caching the joined DataFrame...")
    # TODO: Implement cache trigger
    
    print("✅ Data cached successfully!")
    
    # TODO: Perform the same aggregations (should be faster now)
    print("\nPerforming aggregations on cached data...")
    
    # Aggregation 1: Total transactions
    total_transactions = None  # TODO: Implement
    print(f"Total Transactions: {total_transactions}")
    
    # Aggregation 2: Total revenue
    total_revenue = None  # TODO: Implement
    print(f"Total Revenue: ${total_revenue}")
    
    # Aggregation 3: Average transaction amount
    avg_amount = None  # TODO: Implement
    print(f"Average Transaction: ${avg_amount}")
    
    # Aggregation 4: Transactions by country
    country_stats = None  # TODO: Implement
    print("\nTransactions by Country:")
    # TODO: Show results
    
    # Aggregation 5: Revenue by category
    category_revenue = None  # TODO: Implement
    print("\nRevenue by Category:")
    # TODO: Show results
    
    end_time = time.time()
    execution_time = end_time - start_time
    
    print(f"\n⏱️  Cached Execution Time: {execution_time:.2f} seconds")
    print("="*60)
    
    # TODO: Unpersist the cached data
    # Hint: Use .unpersist() method
    
    return execution_time


# ============================================================================
# ACTIVITY 3: Strategic Partitioning Implementation
# ============================================================================

def optimized_with_partitioning(customers_df, products_df, transactions_df):
    """
    TODO: Implement optimization with PARTITIONING
    
    Tasks:
    1. Check current number of partitions
    2. Repartition DataFrames on join keys
    3. Perform joins on partitioned data
    4. Cache the result
    5. Perform aggregations
    6. Compare performance
    """
    print("\n" + "="*60)
    print("ACTIVITY 3: OPTIMIZED WITH PARTITIONING")
    print("="*60)
    
    start_time = time.time()
    
    # TODO: Check current partitions
    print(f"Current partitions - Transactions: {transactions_df.rdd.getNumPartitions()}")
    print(f"Current partitions - Customers: {customers_df.rdd.getNumPartitions()}")
    print(f"Current partitions - Products: {products_df.rdd.getNumPartitions()}")
    
    # TODO: Repartition on join keys
    # Hint: Use .repartition(num_partitions, "column_name")
    print("\nRepartitioning data on join keys...")
    
    transactions_partitioned = None  # TODO: Repartition on "customer_id"
    customers_partitioned = None  # TODO: Repartition on "customer_id"
    products_partitioned = None  # TODO: Repartition on "product_id"
    
    # TODO: Verify new partition counts
    print(f"New partitions - Transactions: {transactions_partitioned.rdd.getNumPartitions() if transactions_partitioned else 'N/A'}")
    
    # TODO: Perform joins on partitioned data
    transactions_with_customers = None  # TODO: Implement join
    full_data = None  # TODO: Implement join
    
    # TODO: Cache the partitioned and joined data
    # TODO: Implement caching
    
    # TODO: Trigger cache
    print("Caching partitioned data...")
    # TODO: Implement
    
    # TODO: Perform aggregations
    print("\nPerforming aggregations on partitioned and cached data...")
    
    total_transactions = None  # TODO: Implement
    print(f"Total Transactions: {total_transactions}")
    
    total_revenue = None  # TODO: Implement
    print(f"Total Revenue: ${total_revenue}")
    
    avg_amount = None  # TODO: Implement
    print(f"Average Transaction: ${avg_amount}")
    
    country_stats = None  # TODO: Implement
    print("\nTransactions by Country:")
    # TODO: Show results
    
    category_revenue = None  # TODO: Implement
    print("\nRevenue by Category:")
    # TODO: Show results
    
    end_time = time.time()
    execution_time = end_time - start_time
    
    print(f"\n⏱️  Partitioned + Cached Execution Time: {execution_time:.2f} seconds")
    print("="*60)
    
    # TODO: Unpersist
    
    return execution_time


# ============================================================================
# MAIN EXECUTION
# ============================================================================

def main():
    """
    Main execution function
    """
    print("="*60)
    print("SPARK PERFORMANCE OPTIMIZATION LAB")
    print("="*60)
    
    # TODO: Create Spark session
    spark = create_spark_session()
    
    if spark is None:
        print("❌ Error: Spark session not created. Please implement create_spark_session()")
        return
    
    # Generate sample data
    customers_df, products_df, transactions_df = generate_sample_data(spark)
    
    # Activity 1: Baseline
    full_data, baseline_time = baseline_analysis(customers_df, products_df, transactions_df)
    
    # Activity 2: With Caching
    cached_time = optimized_with_caching(customers_df, products_df, transactions_df)
    
    # Activity 3: With Partitioning
    partitioned_time = optimized_with_partitioning(customers_df, products_df, transactions_df)
    
    # Performance Summary
    print("\n" + "="*60)
    print("PERFORMANCE SUMMARY")
    print("="*60)
    print(f"Baseline Time:              {baseline_time:.2f} seconds")
    print(f"Cached Time:                {cached_time:.2f} seconds")
    print(f"Partitioned + Cached Time:  {partitioned_time:.2f} seconds")
    
    if baseline_time > 0:
        cache_improvement = ((baseline_time - cached_time) / baseline_time) * 100
        partition_improvement = ((baseline_time - partitioned_time) / baseline_time) * 100
        
        print(f"\nCaching Improvement:        {cache_improvement:.1f}%")
        print(f"Partitioning Improvement:   {partition_improvement:.1f}%")
    
    print("="*60)
    
    # Stop Spark session
    spark.stop()
    print("\n✅ Lab completed! Check Spark UI for detailed execution plans.")


if __name__ == "__main__":
    main()
