# Spark Performance Optimization Lab

## 🎯 Project Overview

This project demonstrates advanced Apache Spark optimization techniques focusing on **caching** and **partitioning** strategies to improve data processing performance. Based on real-world case studies from companies like Netflix and Pepperdata, this lab provides hands-on experience with performance optimization that can achieve 30-70% improvements in execution time.

## 📁 Project Structure

```
Spark_DE/
├── lab_instruction.md                    # Detailed lab instructions and activities
├── spark_optimization_starter.py         # Starter code with TODO sections
├── spark_optimization_solution.py        # Complete solution with explanations
├── README.md                             # This file
└── requirements.txt                      # Python dependencies
```

## 🚀 Getting Started

### Prerequisites

- Python 3.7 or higher
- Apache Spark 3.x
- Java 8 or 11 (required for Spark)

### Installation

1. **Clone or download this project**

2. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

3. **Verify Spark installation:**
   ```bash
   python -c "from pyspark.sql import SparkSession; print('Spark is ready!')"
   ```

### Running the Lab

#### Option 1: Work through the starter code (Recommended for learning)

```bash
python spark_optimization_starter.py
```

Complete the TODO sections in the starter code following the lab instructions.

#### Option 2: Run the complete solution

```bash
python spark_optimization_solution.py
```

This will execute all optimization scenarios and display performance comparisons.

## 📊 What You'll Learn

### Activity 1: Baseline Performance Analysis
- Establish baseline metrics without optimization
- Identify performance bottlenecks
- Understand Spark's lazy evaluation model

### Activity 2: Intelligent Caching
- Implement `.cache()` for frequently accessed DataFrames
- Understand when caching improves performance
- Monitor cache usage in Spark UI

### Activity 3: Strategic Partitioning
- Repartition data on join keys
- Minimize shuffle operations
- Optimize data distribution across executors

### Bonus: Broadcast Joins
- Use broadcast hints for small dimension tables
- Eliminate shuffle operations entirely
- Achieve maximum join performance

## 🎓 Learning Outcomes

By completing this lab, you will be able to:

✅ Analyze Spark execution plans to identify optimization opportunities  
✅ Apply intelligent caching to reduce computation costs  
✅ Implement strategic partitioning to minimize network shuffles  
✅ Measure and validate performance improvements  
✅ Use Spark UI to monitor and debug performance issues  

## 📈 Expected Performance Improvements

Based on the sample data (10K customers, 50K transactions, 500 products):

| Strategy | Typical Improvement |
|----------|-------------------|
| Caching | 20-40% faster |
| Partitioning + Caching | 30-60% faster |
| Broadcast Joins | 40-70% faster |

*Actual results may vary based on data size and system resources*

## 🛠️ Monitoring Performance

### Spark UI
Access the Spark UI while your application is running:
- URL: `http://localhost:4040`
- Monitor: Jobs, Stages, Storage, Executors, SQL queries

### Key Metrics to Watch
- **Execution Time**: Total time for job completion
- **Shuffle Read/Write**: Data transferred across network
- **Storage Memory**: Cached data size
- **Task Distribution**: Parallelism across executors

## 💡 Best Practices

1. **Cache Wisely**: Only cache DataFrames that are reused multiple times
2. **Partition Strategically**: Align partitions with join/filter columns
3. **Broadcast Small Tables**: Use broadcast joins for dimension tables < 10MB
4. **Monitor Memory**: Avoid caching more data than available memory
5. **Measure Everything**: Always validate optimizations with metrics

## 🔍 Common Issues & Solutions

### Issue: "Out of Memory" errors
**Solution**: Reduce data size, increase executor memory, or use `persist(MEMORY_AND_DISK)`

### Issue: Cached data not appearing in Storage tab
**Solution**: Execute an action (`.count()`, `.show()`) after `.cache()` to trigger caching

### Issue: Partitioning doesn't improve performance
**Solution**: Ensure you're partitioning on columns used in joins or filters

### Issue: Spark UI not accessible
**Solution**: Check if port 4040 is available, or look for alternate port in console output

## 📚 Additional Resources

- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [PySpark API Reference](https://spark.apache.org/docs/latest/api/python/)
- [Spark Performance Tuning Guide](https://spark.apache.org/docs/latest/tuning.html)
- [Spark SQL Guide](https://spark.apache.org/docs/latest/sql-programming-guide.html)

## 🎯 Practice Challenges

After completing the main lab, try these challenges:

1. **Challenge 1**: Implement a custom partitioner for skewed data
2. **Challenge 2**: Compare `cache()` vs `persist()` with different storage levels
3. **Challenge 3**: Optimize a multi-stage pipeline with multiple joins
4. **Challenge 4**: Implement adaptive query execution (AQE) optimizations

## 📝 Assessment Criteria

- **Code Correctness** (40%): All TODO sections completed correctly
- **Performance** (30%): Measurable improvements achieved
- **Code Quality** (20%): Clean, readable, well-commented code
- **Understanding** (10%): Comments explain optimization decisions

## 🤝 Contributing

Found an issue or have suggestions? Feel free to:
- Report bugs
- Suggest improvements
- Share your optimization results

## 📄 License

This project is created for educational purposes.

## 🙏 Acknowledgments

This lab is inspired by real-world optimization case studies from:
- Netflix recommendation pipeline optimizations
- Pepperdata Extole performance improvements
- Apache Spark best practices documentation

---

**Happy Learning! 🚀**

For questions or support, refer to the lab instructions or Spark documentation.
