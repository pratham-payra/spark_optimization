"""
Test Script for Spark Optimization Lab
This script helps verify your implementation and compare performance
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as _sum, avg
import time
import sys

def test_spark_session_creation():
    """Test if Spark session can be created successfully"""
    print("\n" + "="*60)
    print("TEST 1: Spark Session Creation")
    print("="*60)
    
    try:
        spark = SparkSession.builder \
            .appName("Test Spark Session") \
            .master("local[*]") \
            .getOrCreate()
        
        print("✅ PASS: Spark session created successfully")
        print(f"   Spark Version: {spark.version}")
        
        spark.stop()
        return True
    except Exception as e:
        print(f"❌ FAIL: Could not create Spark session")
        print(f"   Error: {str(e)}")
        return False


def test_data_generation():
    """Test if sample data can be generated"""
    print("\n" + "="*60)
    print("TEST 2: Data Generation")
    print("="*60)
    
    try:
        spark = SparkSession.builder \
            .appName("Test Data Generation") \
            .master("local[*]") \
            .getOrCreate()
        
        spark.sparkContext.setLogLevel("ERROR")
        
        # Create small test dataset
        customers_data = [(1, "Alice", "alice@email.com", "USA"),
                         (2, "Bob", "bob@email.com", "UK")]
        customers_df = spark.createDataFrame(customers_data, 
                                            ["customer_id", "customer_name", "email", "country"])
        
        count = customers_df.count()
        
        if count == 2:
            print("✅ PASS: Data generation works correctly")
            print(f"   Created DataFrame with {count} rows")
            spark.stop()
            return True
        else:
            print(f"❌ FAIL: Expected 2 rows, got {count}")
            spark.stop()
            return False
            
    except Exception as e:
        print(f"❌ FAIL: Data generation failed")
        print(f"   Error: {str(e)}")
        return False


def test_caching():
    """Test if caching works correctly"""
    print("\n" + "="*60)
    print("TEST 3: Caching Functionality")
    print("="*60)
    
    try:
        spark = SparkSession.builder \
            .appName("Test Caching") \
            .master("local[*]") \
            .getOrCreate()
        
        spark.sparkContext.setLogLevel("ERROR")
        
        # Create test data
        data = [(i, f"value_{i}") for i in range(1000)]
        df = spark.createDataFrame(data, ["id", "value"])
        
        # Test without cache
        start = time.time()
        df.count()
        df.count()
        no_cache_time = time.time() - start
        
        # Test with cache
        df.cache()
        start = time.time()
        df.count()  # First count triggers cache
        df.count()  # Second count uses cache
        cache_time = time.time() - start
        
        df.unpersist()
        
        print("✅ PASS: Caching works correctly")
        print(f"   Without cache: {no_cache_time:.4f}s")
        print(f"   With cache: {cache_time:.4f}s")
        
        if cache_time < no_cache_time:
            print("   ✅ Caching improved performance!")
        
        spark.stop()
        return True
        
    except Exception as e:
        print(f"❌ FAIL: Caching test failed")
        print(f"   Error: {str(e)}")
        return False


def test_partitioning():
    """Test if partitioning works correctly"""
    print("\n" + "="*60)
    print("TEST 4: Partitioning Functionality")
    print("="*60)
    
    try:
        spark = SparkSession.builder \
            .appName("Test Partitioning") \
            .master("local[*]") \
            .getOrCreate()
        
        spark.sparkContext.setLogLevel("ERROR")
        
        # Create test data
        data = [(i, f"category_{i % 5}") for i in range(1000)]
        df = spark.createDataFrame(data, ["id", "category"])
        
        original_partitions = df.rdd.getNumPartitions()
        
        # Repartition
        df_repartitioned = df.repartition(8, "category")
        new_partitions = df_repartitioned.rdd.getNumPartitions()
        
        print("✅ PASS: Partitioning works correctly")
        print(f"   Original partitions: {original_partitions}")
        print(f"   After repartition: {new_partitions}")
        
        if new_partitions == 8:
            print("   ✅ Repartitioning to 8 partitions successful!")
        
        spark.stop()
        return True
        
    except Exception as e:
        print(f"❌ FAIL: Partitioning test failed")
        print(f"   Error: {str(e)}")
        return False


def test_joins():
    """Test if joins work correctly"""
    print("\n" + "="*60)
    print("TEST 5: Join Operations")
    print("="*60)
    
    try:
        spark = SparkSession.builder \
            .appName("Test Joins") \
            .master("local[*]") \
            .getOrCreate()
        
        spark.sparkContext.setLogLevel("ERROR")
        
        # Create test data
        customers = [(1, "Alice"), (2, "Bob"), (3, "Charlie")]
        orders = [(1, 1, 100), (2, 2, 200), (3, 1, 150)]
        
        customers_df = spark.createDataFrame(customers, ["customer_id", "name"])
        orders_df = spark.createDataFrame(orders, ["order_id", "customer_id", "amount"])
        
        # Perform join
        joined = orders_df.join(customers_df, "customer_id", "inner")
        result_count = joined.count()
        
        if result_count == 3:
            print("✅ PASS: Join operations work correctly")
            print(f"   Joined {result_count} rows successfully")
        else:
            print(f"❌ FAIL: Expected 3 rows, got {result_count}")
            spark.stop()
            return False
        
        spark.stop()
        return True
        
    except Exception as e:
        print(f"❌ FAIL: Join test failed")
        print(f"   Error: {str(e)}")
        return False


def test_aggregations():
    """Test if aggregations work correctly"""
    print("\n" + "="*60)
    print("TEST 6: Aggregation Operations")
    print("="*60)
    
    try:
        spark = SparkSession.builder \
            .appName("Test Aggregations") \
            .master("local[*]") \
            .getOrCreate()
        
        spark.sparkContext.setLogLevel("ERROR")
        
        # Create test data
        data = [(1, "A", 100), (2, "A", 200), (3, "B", 150), (4, "B", 250)]
        df = spark.createDataFrame(data, ["id", "category", "amount"])
        
        # Test aggregations
        total = df.agg(_sum("amount")).collect()[0][0]
        avg_amount = df.agg(avg("amount")).collect()[0][0]
        grouped = df.groupBy("category").agg(_sum("amount").alias("total"))
        
        if total == 700 and avg_amount == 175.0:
            print("✅ PASS: Aggregation operations work correctly")
            print(f"   Total sum: {total}")
            print(f"   Average: {avg_amount}")
        else:
            print(f"❌ FAIL: Aggregation results incorrect")
            spark.stop()
            return False
        
        spark.stop()
        return True
        
    except Exception as e:
        print(f"❌ FAIL: Aggregation test failed")
        print(f"   Error: {str(e)}")
        return False


def run_all_tests():
    """Run all tests and provide summary"""
    print("\n" + "="*60)
    print("SPARK OPTIMIZATION LAB - TEST SUITE")
    print("="*60)
    print("Running comprehensive tests to verify your environment...")
    
    tests = [
        ("Spark Session Creation", test_spark_session_creation),
        ("Data Generation", test_data_generation),
        ("Caching", test_caching),
        ("Partitioning", test_partitioning),
        ("Join Operations", test_joins),
        ("Aggregations", test_aggregations)
    ]
    
    results = []
    for test_name, test_func in tests:
        try:
            result = test_func()
            results.append((test_name, result))
        except Exception as e:
            print(f"\n❌ Test '{test_name}' crashed: {str(e)}")
            results.append((test_name, False))
    
    # Print summary
    print("\n" + "="*60)
    print("TEST SUMMARY")
    print("="*60)
    
    passed = sum(1 for _, result in results if result)
    total = len(results)
    
    for test_name, result in results:
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"{status}: {test_name}")
    
    print("-"*60)
    print(f"Results: {passed}/{total} tests passed ({(passed/total)*100:.0f}%)")
    print("="*60)
    
    if passed == total:
        print("\n🎉 All tests passed! Your environment is ready for the lab.")
        print("   You can now run: python spark_optimization_starter.py")
    else:
        print("\n⚠️  Some tests failed. Please check your Spark installation.")
        print("   Refer to README.md for troubleshooting steps.")
    
    return passed == total


if __name__ == "__main__":
    success = run_all_tests()
    sys.exit(0 if success else 1)
