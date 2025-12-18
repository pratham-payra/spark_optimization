"""
Performance Comparison Tool
Compare different optimization strategies side-by-side
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum, avg, broadcast
import time
import random
from datetime import datetime, timedelta
import matplotlib.pyplot as plt
import pandas as pd


def create_spark_session():
    """Create Spark session with optimized configuration"""
    spark = SparkSession.builder \
        .appName("Performance Comparison") \
        .master("local[*]") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def generate_data(spark, size="medium"):
    """Generate test data with configurable size"""
    sizes = {
        "small": (1000, 5000, 100),
        "medium": (10000, 50000, 500),
        "large": (50000, 250000, 2000)
    }
    
    num_customers, num_transactions, num_products = sizes.get(size, sizes["medium"])
    
    print(f"\nGenerating {size} dataset...")
    print(f"  Customers: {num_customers:,}")
    print(f"  Transactions: {num_transactions:,}")
    print(f"  Products: {num_products:,}")
    
    # Generate customers
    countries = ['USA', 'UK', 'CANADA', 'GERMANY', 'FRANCE']
    customers_data = [(i, f"Customer_{i}", random.choice(countries)) 
                      for i in range(1, num_customers + 1)]
    customers_df = spark.createDataFrame(customers_data, ["customer_id", "name", "country"])
    
    # Generate products
    categories = ['Electronics', 'Clothing', 'Books', 'Home', 'Sports']
    products_data = [(i, f"Product_{i}", random.choice(categories)) 
                     for i in range(1, num_products + 1)]
    products_df = spark.createDataFrame(products_data, ["product_id", "name", "category"])
    
    # Generate transactions
    transactions_data = [
        (i, random.randint(1, num_customers), random.randint(1, num_products), 
         round(random.uniform(10, 500), 2))
        for i in range(1, num_transactions + 1)
    ]
    transactions_df = spark.createDataFrame(
        transactions_data, 
        ["transaction_id", "customer_id", "product_id", "amount"]
    )
    
    return customers_df, products_df, transactions_df


def benchmark_no_optimization(customers_df, products_df, transactions_df):
    """Baseline: No optimization"""
    start = time.time()
    
    # Join operations
    joined = transactions_df.join(customers_df, "customer_id") \
                           .join(products_df, "product_id")
    
    # Multiple aggregations (triggers recomputation)
    total_count = joined.count()
    total_revenue = joined.agg(_sum("amount")).collect()[0][0]
    avg_amount = joined.agg(avg("amount")).collect()[0][0]
    by_country = joined.groupBy("country").count().collect()
    by_category = joined.groupBy("category").agg(_sum("amount")).collect()
    
    return time.time() - start


def benchmark_with_cache(customers_df, products_df, transactions_df):
    """With caching optimization"""
    start = time.time()
    
    # Join and cache
    joined = transactions_df.join(customers_df, "customer_id") \
                           .join(products_df, "product_id")
    joined.cache()
    
    # Trigger cache
    joined.count()
    
    # Multiple aggregations (uses cache)
    total_count = joined.count()
    total_revenue = joined.agg(_sum("amount")).collect()[0][0]
    avg_amount = joined.agg(avg("amount")).collect()[0][0]
    by_country = joined.groupBy("country").count().collect()
    by_category = joined.groupBy("category").agg(_sum("amount")).collect()
    
    joined.unpersist()
    
    return time.time() - start


def benchmark_with_partitioning(customers_df, products_df, transactions_df):
    """With partitioning optimization"""
    start = time.time()
    
    # Repartition on join keys
    transactions_part = transactions_df.repartition(8, "customer_id")
    customers_part = customers_df.repartition(8, "customer_id")
    products_part = products_df.repartition(8, "product_id")
    
    # Join and cache
    joined = transactions_part.join(customers_part, "customer_id") \
                             .repartition(8, "product_id") \
                             .join(products_part, "product_id")
    joined.cache()
    joined.count()
    
    # Aggregations
    total_count = joined.count()
    total_revenue = joined.agg(_sum("amount")).collect()[0][0]
    avg_amount = joined.agg(avg("amount")).collect()[0][0]
    by_country = joined.groupBy("country").count().collect()
    by_category = joined.groupBy("category").agg(_sum("amount")).collect()
    
    joined.unpersist()
    
    return time.time() - start


def benchmark_with_broadcast(customers_df, products_df, transactions_df):
    """With broadcast join optimization"""
    start = time.time()
    
    # Broadcast small tables
    joined = transactions_df.join(broadcast(customers_df), "customer_id") \
                           .join(broadcast(products_df), "product_id")
    joined.cache()
    joined.count()
    
    # Aggregations
    total_count = joined.count()
    total_revenue = joined.agg(_sum("amount")).collect()[0][0]
    avg_amount = joined.agg(avg("amount")).collect()[0][0]
    by_country = joined.groupBy("country").count().collect()
    by_category = joined.groupBy("category").agg(_sum("amount")).collect()
    
    joined.unpersist()
    
    return time.time() - start


def run_comparison(data_size="medium"):
    """Run all benchmarks and compare results"""
    print("="*70)
    print("SPARK OPTIMIZATION PERFORMANCE COMPARISON")
    print("="*70)
    
    spark = create_spark_session()
    customers_df, products_df, transactions_df = generate_data(spark, data_size)
    
    strategies = [
        ("No Optimization", benchmark_no_optimization),
        ("With Caching", benchmark_with_cache),
        ("With Partitioning + Cache", benchmark_with_partitioning),
        ("With Broadcast Join", benchmark_with_broadcast)
    ]
    
    results = {}
    
    print("\n" + "="*70)
    print("Running benchmarks...")
    print("="*70)
    
    for name, benchmark_func in strategies:
        print(f"\n⏱️  Testing: {name}...")
        try:
            exec_time = benchmark_func(customers_df, products_df, transactions_df)
            results[name] = exec_time
            print(f"   Completed in {exec_time:.2f} seconds")
        except Exception as e:
            print(f"   ❌ Failed: {str(e)}")
            results[name] = None
    
    # Display results
    print("\n" + "="*70)
    print("RESULTS SUMMARY")
    print("="*70)
    
    baseline = results.get("No Optimization", 0)
    
    print(f"\n{'Strategy':<30} {'Time (s)':<12} {'Speedup':<15} {'Improvement':<15}")
    print("-"*70)
    
    for name, exec_time in results.items():
        if exec_time is not None:
            if baseline > 0 and name != "No Optimization":
                speedup = baseline / exec_time
                improvement = ((baseline - exec_time) / baseline) * 100
                print(f"{name:<30} {exec_time:>8.2f}s    {speedup:>6.2f}x       {improvement:>6.1f}%")
            else:
                print(f"{name:<30} {exec_time:>8.2f}s    {'--':<12} {'--':<15}")
    
    print("="*70)
    
    # Create visualization
    try:
        create_visualization(results, data_size)
    except ImportError:
        print("\n💡 Install matplotlib to see performance charts: pip install matplotlib")
    
    spark.stop()
    
    return results


def create_visualization(results, data_size):
    """Create performance comparison chart"""
    # Filter out None values
    valid_results = {k: v for k, v in results.items() if v is not None}
    
    if not valid_results:
        return
    
    # Create bar chart
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5))
    
    # Chart 1: Execution time
    strategies = list(valid_results.keys())
    times = list(valid_results.values())
    colors = ['#e74c3c', '#3498db', '#2ecc71', '#f39c12']
    
    ax1.barh(strategies, times, color=colors[:len(strategies)])
    ax1.set_xlabel('Execution Time (seconds)')
    ax1.set_title(f'Execution Time Comparison ({data_size.capitalize()} Dataset)')
    ax1.grid(axis='x', alpha=0.3)
    
    # Add value labels
    for i, v in enumerate(times):
        ax1.text(v, i, f' {v:.2f}s', va='center')
    
    # Chart 2: Speedup
    baseline = valid_results.get("No Optimization", times[0])
    speedups = [baseline / t for t in times]
    
    ax2.barh(strategies, speedups, color=colors[:len(strategies)])
    ax2.set_xlabel('Speedup (x times faster)')
    ax2.set_title('Speedup Compared to Baseline')
    ax2.axvline(x=1, color='red', linestyle='--', alpha=0.5, label='Baseline')
    ax2.grid(axis='x', alpha=0.3)
    ax2.legend()
    
    # Add value labels
    for i, v in enumerate(speedups):
        ax2.text(v, i, f' {v:.2f}x', va='center')
    
    plt.tight_layout()
    plt.savefig('performance_comparison.png', dpi=150, bbox_inches='tight')
    print("\n📊 Performance chart saved as 'performance_comparison.png'")
    
    try:
        plt.show()
    except:
        pass  # In case display is not available


if __name__ == "__main__":
    import sys
    
    # Allow command line argument for data size
    data_size = sys.argv[1] if len(sys.argv) > 1 else "medium"
    
    if data_size not in ["small", "medium", "large"]:
        print("Usage: python compare_performance.py [small|medium|large]")
        print("Defaulting to 'medium'")
        data_size = "medium"
    
    results = run_comparison(data_size)
    
    print("\n✅ Comparison complete!")
    print("💡 Try different data sizes: python compare_performance.py [small|medium|large]")
