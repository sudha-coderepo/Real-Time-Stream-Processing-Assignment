import os
import time
import urllib.request
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window, avg, round as spark_round
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, TimestampType

def setup_hadoop_winutils():
    """
    Downloads Hadoop Windows binaries (winutils.exe and hadoop.dll) 
    if they are not present, and configures HADOOP_HOME and PATH.
    This bypasses the java.lang.UnsatisfiedLinkError on Windows.
    """
    base_dir = os.path.dirname(os.path.abspath(__file__))
    hadoop_dir = os.path.join(base_dir, "hadoop")
    bin_dir = os.path.join(hadoop_dir, "bin")
    
    os.makedirs(bin_dir, exist_ok=True)
    
    hadoop_dll = os.path.join(bin_dir, "hadoop.dll")
    winutils_exe = os.path.join(bin_dir, "winutils.exe")
    
    # Raw file URLs matching Hadoop 3.3.6 (standard for modern PySpark versions)
    dll_url = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/hadoop.dll"
    exe_url = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/winutils.exe"
    
    try:
        if not os.path.exists(hadoop_dll):
            print(f"Downloading hadoop.dll to {hadoop_dll}...")
            urllib.request.urlretrieve(dll_url, hadoop_dll)
            print("hadoop.dll downloaded successfully.")
        
        if not os.path.exists(winutils_exe):
            print(f"Downloading winutils.exe to {winutils_exe}...")
            urllib.request.urlretrieve(exe_url, winutils_exe)
            print("winutils.exe downloaded successfully.")
            
        # Set environment variables in current process context so PySpark's JVM inherits them
        os.environ["HADOOP_HOME"] = hadoop_dir
        os.environ["PATH"] = bin_dir + os.pathsep + os.environ.get("PATH", "")
        print(f"Hadoop configuration completed. HADOOP_HOME={hadoop_dir}\n")
    except Exception as e:
        print(f"Warning: Failed to download winutils: {e}\n")

# Run Hadoop Windows configurations
setup_hadoop_winutils()

# Initialize Spark Session configured for clean local console running
spark = (
    SparkSession.builder
    .appName("ICUPatientHeartRateMonitoring")
    .config("spark.sql.shuffle.partitions", "2")  # Minimize shuffle partitions for local performance
    .config("spark.driver.bindAddress", "127.0.0.1")  # Force binding to local network interface
    .getOrCreate()
)

# Suppress verbose Spark logging to keep console clear for alerts
spark.sparkContext.setLogLevel("ERROR")

# Define paths
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STREAM_DIR = os.path.join(BASE_DIR, "stream_input")

# Ensure stream input directory exists
os.makedirs(STREAM_DIR, exist_ok=True)

# Explicitly define schema matching the IoMT Vital Signs dataset
vital_schema = StructType([
    StructField("timestamp",            TimestampType(), True),
    StructField("patient_id",           StringType(),    True),
    StructField("heart_rate",           IntegerType(),   True),
    StructField("spo2",                 FloatType(),     True),
    StructField("systolic_bp",          IntegerType(),   True),
    StructField("diastolic_bp",         IntegerType(),   True),
    StructField("body_temp",            FloatType(),     True),
    StructField("fall_detection",       StringType(),    True),
    StructField("predicted_disease",    StringType(),    True),
    StructField("data_accuracy",        IntegerType(),   True),
    StructField("heart_rate_alert",     StringType(),    True),
    StructField("spo2_alert",           StringType(),    True),
    StructField("blood_pressure_alert", StringType(),    True),
    StructField("temp_alert",           StringType(),    True),
])

print(f"Watching directory for streaming CSV files: {STREAM_DIR}")

# 1. Ingest Data Stream using readStream
vitals_stream = (
    spark.readStream
    .schema(vital_schema)
    .option("header", "true")
    .option("maxFilesPerTrigger", 1)  # Process one file per micro-batch to simulate continuous data flow
    .csv(STREAM_DIR)
)

# 2. State bounding using withWatermark
# In production, we use a 5-minute watermark to handle late events. For this local simulation,
# we use a 10-second watermark so that windows finalize and write to our append sink without
# excessive delays, allowing us to validate consecutive window alerts within a short run.
watermarked_stream = vitals_stream.withWatermark("timestamp", "10 seconds")

# 3. Windowed aggregation with Tumbling Window of 2 minutes
windowed_averages = (
    watermarked_stream
    .groupBy(
        window(col("timestamp"), "2 minutes"),
        col("patient_id")
    )
    .agg(
        spark_round(avg("heart_rate"), 1).alias("avg_hr"),
        spark_round(avg("spo2"), 1).alias("avg_spo2")
    )
)

# 4. Write output stream to an in-memory sink to allow complex SQL query checks
# We use 'append' output mode so that Spark's state store can safely evict old window state
# after it passes the watermark. This prevents state memory growth (OOM errors) in production.
# In 'append' mode, aggregated windows are written to the sink ONLY after they are finalized.
query = (
    windowed_averages
    .writeStream
    .format("memory")
    .queryName("tumbling_vitals")
    .outputMode("append")
    .start()
)

print("\n--- Pipeline Started Successfully ---")
print("Evaluating patient vital streams...")
print("Clinical Alert Condition: Sustained Heart Rate > 100 bpm in two consecutive tumbling 2-minute windows.\n")

# Clinical Alert Query using LAG over window boundaries on the in-memory state table
alert_sql = """
    WITH ConsecutiveWindows AS (
        SELECT 
            patient_id,
            window.start AS current_window_start,
            window.end AS current_window_end,
            avg_hr AS current_avg_hr,
            LAG(avg_hr, 1) OVER (PARTITION BY patient_id ORDER BY window.start) AS prev_avg_hr,
            LAG(window.end, 1) OVER (PARTITION BY patient_id ORDER BY window.start) AS prev_window_end
        FROM tumbling_vitals
    )
    SELECT 
        patient_id,
        prev_window_end AS previous_window_end,
        current_window_start AS current_window_start,
        prev_avg_hr AS previous_avg_hr,
        current_avg_hr AS current_avg_hr,
        'CLINICAL ALERT: SUSTAINED ELEVATED HEART RATE' AS status
    FROM ConsecutiveWindows
    WHERE current_avg_hr > 100.0 
      AND prev_avg_hr > 100.0
      AND current_window_start = prev_window_end
"""

try:
    # Run the query checking loop to output active alerts to console
    while query.isActive:
        print("\n" + "="*80)
        print(f"[{time.strftime('%H:%M:%S')}] CHECKING FOR CLINICAL ALERTS...")
        print("="*80)
        
        # Display the aggregated windows in memory for transparency
        print("\n[ACTIVE STATE STORE - TUMBLING WINDOW AVERAGES]")
        spark.sql("""
            SELECT 
                patient_id,
                window.start AS window_start,
                window.end AS window_end,
                avg_hr,
                avg_spo2
            FROM tumbling_vitals
            ORDER BY window.start DESC, patient_id
            LIMIT 10
        """).show(truncate=False)
        
        # Check and display the triggered alerts
        print("[TRIGGERED CLINICAL ALERTS]")
        alerts_df = spark.sql(alert_sql)
        alerts_df.show(truncate=False)
        
        time.sleep(5)
        
except KeyboardInterrupt:
    print("\nShutting down streaming job...")
finally:
    query.stop()
    spark.stop()
    print("Streaming pipeline terminated.")
