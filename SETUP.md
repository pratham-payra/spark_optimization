# Setup Guide - Spark Performance Optimization Lab

## 📋 Prerequisites Checklist

Before starting the lab, ensure you have:

- [ ] Python 3.7 or higher installed
- [ ] Java 8 or 11 installed (required for Spark)
- [ ] At least 4GB of available RAM
- [ ] Internet connection (for initial package installation)

## 🔧 Installation Steps

### Step 1: Verify Java Installation

Spark requires Java to run. Check if Java is installed:

```bash
java -version
```

**Expected output:**
```
java version "1.8.0_xxx" or "11.0.x"
```

**If Java is not installed:**
- Download from [Adoptium](https://adoptium.net/) (recommended)
- Or from [Oracle](https://www.oracle.com/java/technologies/downloads/)
- Install Java 8 or 11 (LTS versions)
- Add Java to your system PATH

### Step 2: Verify Python Installation

```bash
python --version
```

**Expected output:**
```
Python 3.7.x or higher
```

**If Python is not installed:**
- Download from [python.org](https://www.python.org/downloads/)
- During installation, check "Add Python to PATH"

### Step 3: Install PySpark

```bash
# Install PySpark
pip install pyspark

# Verify installation
python -c "from pyspark.sql import SparkSession; print('PySpark installed successfully!')"
```

### Step 4: Install Optional Dependencies

```bash
# For enhanced functionality
pip install pandas numpy

# For visualization (optional)
pip install matplotlib seaborn

# Or install all at once
pip install -r requirements.txt
```

### Step 5: Verify Setup

Run the test script to verify everything is working:

```bash
python test_optimization.py
```

**Expected output:**
```
============================================================
SPARK OPTIMIZATION LAB - TEST SUITE
============================================================
✅ PASS: Spark Session Creation
✅ PASS: Data Generation
✅ PASS: Caching
✅ PASS: Partitioning
✅ PASS: Join Operations
✅ PASS: Aggregations

Results: 6/6 tests passed (100%)
🎉 All tests passed! Your environment is ready for the lab.
```

## 🚀 Running the Lab

### Option 1: Learning Mode (Recommended)

Work through the starter code with TODO sections:

```bash
python spark_optimization_starter.py
```

### Option 2: Demo Mode

See the complete solution in action:

```bash
python spark_optimization_solution.py
```

### Option 3: Performance Comparison

Compare all optimization strategies:

```bash
# Medium dataset (default)
python compare_performance.py

# Small dataset (faster)
python compare_performance.py small

# Large dataset (more realistic)
python compare_performance.py large
```

## 🖥️ Monitoring with Spark UI

While your Spark application is running:

1. Open your web browser
2. Navigate to: `http://localhost:4040`
3. Explore the tabs:
   - **Jobs**: All Spark jobs executed
   - **Stages**: Detailed breakdown of each stage
   - **Storage**: Cached DataFrames and memory usage
   - **Environment**: Configuration settings
   - **Executors**: Resource usage
   - **SQL**: Query execution plans

**Note:** If port 4040 is busy, Spark will use 4041, 4042, etc.

## 🔍 Troubleshooting

### Issue: "JAVA_HOME is not set"

**Windows:**
```powershell
# Find Java installation
where java

# Set JAVA_HOME (replace path with your Java installation)
setx JAVA_HOME "C:\Program Files\Java\jdk-11.0.x"
```

**Linux/Mac:**
```bash
# Find Java installation
which java

# Add to ~/.bashrc or ~/.zshrc
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk
export PATH=$JAVA_HOME/bin:$PATH
```

### Issue: "No module named 'pyspark'"

```bash
# Reinstall PySpark
pip uninstall pyspark
pip install pyspark

# Or upgrade to latest version
pip install --upgrade pyspark
```

### Issue: "Port 4040 already in use"

- Spark UI will automatically use the next available port (4041, 4042, etc.)
- Check console output for the actual URL
- Or stop other Spark applications

### Issue: "Out of Memory" errors

**Solution 1: Reduce data size**
```python
# In generate_sample_data() function
customers_df, products_df, transactions_df = generate_sample_data(
    spark,
    num_customers=5000,      # Reduced from 10000
    num_transactions=25000,  # Reduced from 50000
    num_products=250         # Reduced from 500
)
```

**Solution 2: Increase driver memory**
```python
spark = SparkSession.builder \
    .appName("Spark Optimization Lab") \
    .master("local[*]") \
    .config("spark.driver.memory", "4g")  # Increased from 2g
    .getOrCreate()
```

### Issue: Slow performance on Windows

- Ensure you're running in a terminal with administrator privileges
- Disable Windows Defender real-time scanning for the project folder (temporarily)
- Close other memory-intensive applications

### Issue: "Permission denied" errors

**Windows:**
```powershell
# Run PowerShell as Administrator
```

**Linux/Mac:**
```bash
# Add execute permissions
chmod +x *.py
```

## 📊 Expected Performance

### Small Dataset (1K customers, 5K transactions)
- Baseline: ~2-3 seconds
- With Caching: ~1-2 seconds
- With Partitioning: ~1-2 seconds

### Medium Dataset (10K customers, 50K transactions)
- Baseline: ~5-10 seconds
- With Caching: ~3-6 seconds
- With Partitioning: ~2-5 seconds

### Large Dataset (50K customers, 250K transactions)
- Baseline: ~20-40 seconds
- With Caching: ~10-20 seconds
- With Partitioning: ~8-15 seconds

*Times vary based on hardware specifications*

## 💻 System Requirements

### Minimum Requirements
- **CPU**: 2 cores
- **RAM**: 4GB
- **Disk**: 1GB free space
- **OS**: Windows 10, macOS 10.14+, or Linux

### Recommended Requirements
- **CPU**: 4+ cores
- **RAM**: 8GB+
- **Disk**: 2GB+ free space
- **OS**: Latest version

## 📚 Additional Configuration

### Increase Spark Performance

Edit the Spark session configuration:

```python
spark = SparkSession.builder \
    .appName("Spark Optimization Lab") \
    .master("local[*]") \
    .config("spark.driver.memory", "4g") \
    .config("spark.executor.memory", "4g") \
    .config("spark.sql.shuffle.partitions", "16") \
    .config("spark.default.parallelism", "8") \
    .getOrCreate()
```

### Enable Adaptive Query Execution (Spark 3.0+)

```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
```

### Reduce Logging Output

```python
spark.sparkContext.setLogLevel("ERROR")  # Only show errors
# Options: ALL, DEBUG, ERROR, FATAL, INFO, OFF, TRACE, WARN
```

## 🎓 Next Steps

After successful setup:

1. ✅ Read `QUICKSTART.md` for a 5-minute introduction
2. ✅ Review `lab_instruction.md` for detailed activities
3. ✅ Start with `spark_optimization_starter.py`
4. ✅ Compare your solution with `spark_optimization_solution.py`
5. ✅ Experiment with `compare_performance.py`

## 🆘 Getting Help

If you encounter issues:

1. Check this troubleshooting guide
2. Review the error message carefully
3. Search for the error on [Stack Overflow](https://stackoverflow.com/questions/tagged/pyspark)
4. Consult [Spark Documentation](https://spark.apache.org/docs/latest/)

## ✅ Verification Checklist

Before starting the lab, verify:

- [ ] Java is installed and JAVA_HOME is set
- [ ] Python 3.7+ is installed
- [ ] PySpark is installed (`pip list | grep pyspark`)
- [ ] Test script passes all tests (`python test_optimization.py`)
- [ ] Spark UI is accessible at localhost:4040 (when running)
- [ ] You have at least 4GB free RAM

---

**Ready to start? Run:** `python spark_optimization_starter.py`

**Need help? Check:** `README.md` or `QUICKSTART.md`
