"""
Spark Performance Optimization Lab - SOLUTION CODE
Topic: Implementing Caching and Partitioning for Performance Optimization

This solution demonstrates best practices for Spark optimization including:
- Intelligent caching strategies
- Strategic partitioning
- Performance measurement and comparison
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
    Create and configure a Spark session with optimized settings
    """
    spark = SparkSession.builder \
        .appName("Spark Optimization Lab") \
        .master("local[*]") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()
    
    # Set log level to reduce console output
    spark.sparkContext.setLogLevel("WARN")
    
    print("✅ Spark session created successfully")
    print(f"Spark Version: {spark.version}")
    print(f"Spark UI available at: http://localhost:4040")
    
    return spark


def generate_sample_data(spark, num_customers=10000, num_transactions=50000, num_products=500):
    """
    Generate sample e-commerce data for the lab
    """
    print("\n" + "="*60)
    print("GENERATING SAMPLE DATA")
    print("="*60)
    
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
    
    print(f"✅ Generated {customers_df.count()} customers")
    print(f"✅ Generated {products_df.count()} products")
    print(f"✅ Generated {transactions_df.count()} transactions")
    print("="*60)
    
    return customers_df, products_df, transactions_df


def baseline_analysis(customers_df, products_df, transactions_df):
    """
    Perform baseline analysis WITHOUT optimization
    
    This demonstrates the performance WITHOUT caching or partitioning.
    The joined DataFrame is recomputed for each aggregation operation.
    """
    print("\n" + "="*60)
    print("ACTIVITY 1: BASELINE PERFORMANCE ANALYSIS")
    print("="*60)
    print("⚠️  Running WITHOUT optimization - data will be recomputed multiple times")
    
    start_time = time.time()
    
    # Join transactions with customers
    print("\n1. Joining transactions with customers...")
    transactions_with_customers = transactions_df.join(
        customers_df,
        on="customer_id",
        how="inner"
    )
    
    # Join with products
    print("2. Joining with products...")
    full_data = transactions_with_customers.join(
        products_df,
        on="product_id",
        how="inner"
    )
    
    # Perform multiple aggregations (each triggers recomputation)
    print("\n3. Performing multiple aggregations (each recomputes the joins)...")
    
    # Aggregation 1: Total transactions
    print("   - Counting total transactions...")
    total_transactions = full_data.count()
    print(f"     Total Transactions: {total_transactions:,}")
    
    # Aggregation 2: Total revenue
    print("   - Calculating total revenue...")
    total_revenue = full_data.agg(_sum("amount").alias("total_revenue")).collect()[0]["total_revenue"]
    print(f"     Total Revenue: ${total_revenue:,.2f}")
    
    # Aggregation 3: Average transaction amount
    print("   - Calculating average transaction amount...")
    avg_amount = full_data.agg(avg("amount").alias("avg_amount")).collect()[0]["avg_amount"]
    print(f"     Average Transaction: ${avg_amount:.2f}")
    
    # Aggregation 4: Transactions by country
    print("   - Grouping by country...")
    country_stats = full_data.groupBy("country").count().orderBy(col("count").desc())
    print("\n   Transactions by Country:")
    country_stats.show(10, truncate=False)
    
    # Aggregation 5: Revenue by category
    print("   - Calculating revenue by category...")
    category_revenue = full_data.groupBy("category") \
        .agg(_sum("amount").alias("total_revenue")) \
        .orderBy(col("total_revenue").desc())
    print("   Revenue by Category:")
    category_revenue.show(10, truncate=False)
    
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
    Implement the same analysis with CACHING optimization
    
    Key insight: The joined DataFrame is used multiple times, so we cache it
    in memory to avoid recomputing the expensive join operations.
    """
    print("\n" + "="*60)
    print("ACTIVITY 2: OPTIMIZED WITH CACHING")
    print("="*60)
    print("✅ Using .cache() to persist joined data in memory")
    
    start_time = time.time()
    
    # Perform the same joins
    print("\n1. Joining transactions with customers...")
    transactions_with_customers = transactions_df.join(
        customers_df,
        on="customer_id",
        how="inner"
    )
    
    print("2. Joining with products...")
    full_data = transactions_with_customers.join(
        products_df,
        on="product_id",
        how="inner"
    )
    
    # OPTIMIZATION: Cache the joined DataFrame
    print("\n3. Caching the joined DataFrame...")
    full_data.cache()
    
    # Trigger the cache by executing an action
    print("4. Triggering cache with count operation...")
    cache_count = full_data.count()
    print(f"   ✅ Cached {cache_count:,} records in memory")
    
    # Now perform the same aggregations (should be faster)
    print("\n5. Performing aggregations on cached data...")
    
    # Aggregation 1: Total transactions (reads from cache)
    print("   - Counting total transactions (from cache)...")
    total_transactions = full_data.count()
    print(f"     Total Transactions: {total_transactions:,}")
    
    # Aggregation 2: Total revenue (reads from cache)
    print("   - Calculating total revenue (from cache)...")
    total_revenue = full_data.agg(_sum("amount").alias("total_revenue")).collect()[0]["total_revenue"]
    print(f"     Total Revenue: ${total_revenue:,.2f}")
    
    # Aggregation 3: Average transaction amount (reads from cache)
    print("   - Calculating average transaction amount (from cache)...")
    avg_amount = full_data.agg(avg("amount").alias("avg_amount")).collect()[0]["avg_amount"]
    print(f"     Average Transaction: ${avg_amount:.2f}")
    
    # Aggregation 4: Transactions by country (reads from cache)
    print("   - Grouping by country (from cache)...")
    country_stats = full_data.groupBy("country").count().orderBy(col("count").desc())
    print("\n   Transactions by Country:")
    country_stats.show(10, truncate=False)
    
    # Aggregation 5: Revenue by category (reads from cache)
    print("   - Calculating revenue by category (from cache)...")
    category_revenue = full_data.groupBy("category") \
        .agg(_sum("amount").alias("total_revenue")) \
        .orderBy(col("total_revenue").desc())
    print("   Revenue by Category:")
    category_revenue.show(10, truncate=False)
    
    end_time = time.time()
    execution_time = end_time - start_time
    
    print(f"\n⏱️  Cached Execution Time: {execution_time:.2f} seconds")
    print("="*60)
    
    # Clean up: Unpersist the cached data
    full_data.unpersist()
    print("🧹 Cache cleared")
    
    return execution_time


# ============================================================================
# ACTIVITY 3: Strategic Partitioning Implementation
# ============================================================================

def optimized_with_partitioning(customers_df, products_df, transactions_df):
    """
    Implement optimization with PARTITIONING and CACHING
    
    Key insights:
    1. Repartition DataFrames on join keys to minimize shuffle operations
    2. Cache the partitioned and joined data for reuse
    3. This combines both optimization strategies for maximum performance
    """
    print("\n" + "="*60)
    print("ACTIVITY 3: OPTIMIZED WITH PARTITIONING + CACHING")
    print("="*60)
    print("✅ Using strategic partitioning on join keys + caching")
    
    start_time = time.time()
    
    # Check current partitions
    print("\n1. Checking current partition counts...")
    print(f"   Transactions: {transactions_df.rdd.getNumPartitions()} partitions")
    print(f"   Customers: {customers_df.rdd.getNumPartitions()} partitions")
    print(f"   Products: {products_df.rdd.getNumPartitions()} partitions")
    
    # OPTIMIZATION: Repartition on join keys
    print("\n2. Repartitioning data on join keys...")
    num_partitions = 8  # Match spark.sql.shuffle.partitions
    
    transactions_partitioned = transactions_df.repartition(num_partitions, "customer_id")
    customers_partitioned = customers_df.repartition(num_partitions, "customer_id")
    products_partitioned = products_df.repartition(num_partitions, "product_id")
    
    print(f"   ✅ Repartitioned to {num_partitions} partitions each")
    print(f"   Transactions: {transactions_partitioned.rdd.getNumPartitions()} partitions")
    print(f"   Customers: {customers_partitioned.rdd.getNumPartitions()} partitions")
    print(f"   Products: {products_partitioned.rdd.getNumPartitions()} partitions")
    
    # Perform joins on partitioned data
    print("\n3. Joining partitioned data...")
    print("   - Joining transactions with customers (co-located partitions)...")
    transactions_with_customers = transactions_partitioned.join(
        customers_partitioned,
        on="customer_id",
        how="inner"
    )
    
    # Repartition on product_id for the next join
    print("   - Repartitioning on product_id for next join...")
    transactions_with_customers = transactions_with_customers.repartition(num_partitions, "product_id")
    
    print("   - Joining with products (co-located partitions)...")
    full_data = transactions_with_customers.join(
        products_partitioned,
        on="product_id",
        how="inner"
    )
    
    # OPTIMIZATION: Cache the partitioned and joined data
    print("\n4. Caching the partitioned and joined DataFrame...")
    full_data.cache()
    
    # Trigger the cache
    print("5. Triggering cache with count operation...")
    cache_count = full_data.count()
    print(f"   ✅ Cached {cache_count:,} records in memory")
    
    # Perform aggregations on optimized data
    print("\n6. Performing aggregations on partitioned and cached data...")
    
    # Aggregation 1: Total transactions
    print("   - Counting total transactions...")
    total_transactions = full_data.count()
    print(f"     Total Transactions: {total_transactions:,}")
    
    # Aggregation 2: Total revenue
    print("   - Calculating total revenue...")
    total_revenue = full_data.agg(_sum("amount").alias("total_revenue")).collect()[0]["total_revenue"]
    print(f"     Total Revenue: ${total_revenue:,.2f}")
    
    # Aggregation 3: Average transaction amount
    print("   - Calculating average transaction amount...")
    avg_amount = full_data.agg(avg("amount").alias("avg_amount")).collect()[0]["avg_amount"]
    print(f"     Average Transaction: ${avg_amount:.2f}")
    
    # Aggregation 4: Transactions by country
    print("   - Grouping by country...")
    country_stats = full_data.groupBy("country").count().orderBy(col("count").desc())
    print("\n   Transactions by Country:")
    country_stats.show(10, truncate=False)
    
    # Aggregation 5: Revenue by category
    print("   - Calculating revenue by category...")
    category_revenue = full_data.groupBy("category") \
        .agg(_sum("amount").alias("total_revenue")) \
        .orderBy(col("total_revenue").desc())
    print("   Revenue by Category:")
    category_revenue.show(10, truncate=False)
    
    end_time = time.time()
    execution_time = end_time - start_time
    
    print(f"\n⏱️  Partitioned + Cached Execution Time: {execution_time:.2f} seconds")
    print("="*60)
    
    # Clean up
    full_data.unpersist()
    print("🧹 Cache cleared")
    
    return execution_time


# ============================================================================
# BONUS: Advanced Optimization Techniques
# ============================================================================

def bonus_broadcast_join(customers_df, products_df, transactions_df):
    """
    BONUS: Demonstrate broadcast join optimization
    
    When one DataFrame is small enough to fit in memory, we can broadcast it
    to all executors to avoid shuffle operations entirely.
    """
    from pyspark.sql.functions import broadcast
    
    print("\n" + "="*60)
    print("BONUS: BROADCAST JOIN OPTIMIZATION")
    print("="*60)
    
    start_time = time.time()
    
    # Products and customers are relatively small - good candidates for broadcast
    print("Broadcasting small DataFrames (products and customers)...")
    
    # Join with broadcast hint
    transactions_with_customers = transactions_df.join(
        broadcast(customers_df),
        on="customer_id",
        how="inner"
    )
    
    full_data = transactions_with_customers.join(
        broadcast(products_df),
        on="product_id",
        how="inner"
    )
    
    # Cache the result
    full_data.cache()
    
    # Perform aggregations
    total_transactions = full_data.count()
    total_revenue = full_data.agg(_sum("amount").alias("total_revenue")).collect()[0]["total_revenue"]
    
    print(f"Total Transactions: {total_transactions:,}")
    print(f"Total Revenue: ${total_revenue:,.2f}")
    
    end_time = time.time()
    execution_time = end_time - start_time
    
    print(f"\n⏱️  Broadcast Join Execution Time: {execution_time:.2f} seconds")
    print("="*60)
    
    full_data.unpersist()
    
    return execution_time


# ============================================================================
# MAIN EXECUTION
# ============================================================================

def main():
    """
    Main execution function - runs all optimization scenarios
    """
    print("="*60)
    print("SPARK PERFORMANCE OPTIMIZATION LAB - SOLUTION")
    print("="*60)
    
    # Create Spark session
    spark = create_spark_session()
    
    # Generate sample data
    customers_df, products_df, transactions_df = generate_sample_data(
        spark,
        num_customers=10000,
        num_transactions=50000,
        num_products=500
    )
    
    # Activity 1: Baseline (no optimization)
    full_data, baseline_time = baseline_analysis(customers_df, products_df, transactions_df)
    
    # Activity 2: With Caching
    cached_time = optimized_with_caching(customers_df, products_df, transactions_df)
    
    # Activity 3: With Partitioning + Caching
    partitioned_time = optimized_with_partitioning(customers_df, products_df, transactions_df)
    
    # Bonus: Broadcast Join
    broadcast_time = bonus_broadcast_join(customers_df, products_df, transactions_df)
    
    # Performance Summary
    print("\n" + "="*60)
    print("📊 PERFORMANCE SUMMARY")
    print("="*60)
    print(f"{'Strategy':<30} {'Time (s)':<12} {'Improvement':<15}")
    print("-"*60)
    print(f"{'1. Baseline (No Optimization)':<30} {baseline_time:>8.2f}s    {'--':<15}")
    
    if baseline_time > 0:
        cache_improvement = ((baseline_time - cached_time) / baseline_time) * 100
        partition_improvement = ((baseline_time - partitioned_time) / baseline_time) * 100
        broadcast_improvement = ((baseline_time - broadcast_time) / baseline_time) * 100
        
        print(f"{'2. With Caching':<30} {cached_time:>8.2f}s    {cache_improvement:>6.1f}% faster")
        print(f"{'3. With Partitioning + Cache':<30} {partitioned_time:>8.2f}s    {partition_improvement:>6.1f}% faster")
        print(f"{'4. With Broadcast Join':<30} {broadcast_time:>8.2f}s    {broadcast_improvement:>6.1f}% faster")
    
    print("="*60)
    
    # Key Takeaways
    print("\n📚 KEY TAKEAWAYS:")
    print("-"*60)
    print("1. Caching eliminates redundant computations for reused DataFrames")
    print("2. Partitioning on join keys reduces shuffle operations")
    print("3. Broadcast joins are ideal for small dimension tables")
    print("4. Combining optimizations yields the best performance")
    print("5. Always measure and validate your optimizations!")
    print("="*60)
    
    # Stop Spark session
    spark.stop()
    print("\n✅ Lab completed successfully!")
    print("💡 Check Spark UI (http://localhost:4040) for detailed execution plans")


if __name__ == "__main__":
    main()
