# Quick Start Guide

## 🚀 Get Running in 5 Minutes

### Step 1: Install Dependencies (2 minutes)

```bash
# Install Python packages
pip install pyspark

# Verify installation
python -c "from pyspark.sql import SparkSession; print('✅ PySpark is ready!')"
```

### Step 2: Choose Your Path (1 minute)

**Option A: Learning Mode (Recommended)**
- Open `spark_optimization_starter.py`
- Follow the TODO comments
- Complete each activity step-by-step

**Option B: Demo Mode**
- Run the complete solution to see results
- Study the implementation
- Modify and experiment

### Step 3: Run the Code (2 minutes)

```bash
# For learning mode
python spark_optimization_starter.py

# For demo mode
python spark_optimization_solution.py
```

### Step 4: Monitor Performance

While the code is running:
1. Open browser to `http://localhost:4040`
2. Explore the Spark UI tabs:
   - **Jobs**: See all Spark jobs
   - **Stages**: Detailed task breakdown
   - **Storage**: View cached DataFrames
   - **SQL**: Query execution plans

## 📊 What to Expect

### Sample Output

```
============================================================
SPARK PERFORMANCE OPTIMIZATION LAB
============================================================
✅ Spark session created successfully
Spark Version: 3.x.x
Spark UI available at: http://localhost:4040

============================================================
GENERATING SAMPLE DATA
============================================================
✅ Generated 10,000 customers
✅ Generated 500 products
✅ Generated 50,000 transactions

============================================================
ACTIVITY 1: BASELINE PERFORMANCE ANALYSIS
============================================================
⏱️  Baseline Execution Time: 8.45 seconds

============================================================
ACTIVITY 2: OPTIMIZED WITH CACHING
============================================================
⏱️  Cached Execution Time: 5.23 seconds

============================================================
ACTIVITY 3: OPTIMIZED WITH PARTITIONING + CACHING
============================================================
⏱️  Partitioned + Cached Execution Time: 3.87 seconds

============================================================
📊 PERFORMANCE SUMMARY
============================================================
Strategy                       Time (s)     Improvement    
------------------------------------------------------------
1. Baseline (No Optimization)     8.45s    --             
2. With Caching                   5.23s     38.1% faster
3. With Partitioning + Cache      3.87s     54.2% faster
```

## 🎯 Key Activities

### Activity 1: Baseline (5-7 min)
- Run unoptimized code
- Record execution time
- Identify bottlenecks

### Activity 2: Caching (5-7 min)
- Add `.cache()` to reused DataFrames
- Trigger cache with action
- Compare performance

### Activity 3: Partitioning (5-7 min)
- Repartition on join keys
- Combine with caching
- Measure improvements

## 💡 Pro Tips

1. **Start Simple**: Complete Activity 1 before moving to optimizations
2. **Watch Spark UI**: Keep it open to see real-time execution
3. **Experiment**: Try different partition numbers and cache strategies
4. **Measure**: Always compare before/after performance
5. **Clean Up**: Use `.unpersist()` to free memory after caching

## 🔧 Troubleshooting

### Problem: "Java not found"
**Solution**: Install Java 8 or 11 from [Adoptium](https://adoptium.net/)

### Problem: Port 4040 already in use
**Solution**: Spark UI will use next available port (4041, 4042, etc.)

### Problem: Slow performance
**Solution**: Reduce data size in `generate_sample_data()` function

### Problem: Out of memory
**Solution**: Reduce `num_transactions` or increase `spark.driver.memory`

## 📚 Next Steps

After completing the basic lab:

1. ✅ Review the solution code explanations
2. ✅ Experiment with different data sizes
3. ✅ Try the bonus broadcast join optimization
4. ✅ Read the full lab instructions for deeper understanding
5. ✅ Explore Spark UI execution plans in detail

## 🎓 Learning Path

```
1. Complete Starter Code → 2. Study Solution → 3. Experiment → 4. Optimize Real Data
```

---

**Ready to optimize? Let's go! 🚀**
