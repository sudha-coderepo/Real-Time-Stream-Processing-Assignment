# ENGR 5785G - Real-Time Stream Processing Assignment

This is my submission for the course stream processing assignment (Scenario B). I built a real-time monitoring engine using Spark Structured Streaming that pulls patient vitals from a watched folder, calculates average heart rates over 2-minute tumbling windows, and flags potential tachycardia if a patient's average heart rate stays above 100 bpm for two consecutive windows.

## Project Structure

*   `data_generator.py`: A script I wrote to simulate patient monitors. It reads the Excel sheet from Kaggle (`patients_data_with_alerts.xlsx`), standardizes the headers, and writes CSV records sequentially to emulate real-time telemetry. I also set it up to trigger a heart rate spike for patient `P003` after 10 seconds so we can see the alert trigger.
*   `pyspark_pipeline.py`: The main Spark engine. It loads the stream, sets up Hadoop dependencies for Windows automatically, aggregates the data, and runs the SQL query checking for consecutive elevated windows.
*   `stream_input`: Watched directory where batches go.
*   `hadoop`: Binaries needed to run Spark on Windows.

## System Execution Guide

You'll need Java JDK 11 and Python. Install the libraries first:
```bash
pip install pyspark pandas openpyxl
```

Now, open two command prompts or terminal windows.

1.  **Terminal 1 (Run the simulator)**:
    ```bash
    python data_generator.py
    ```
    This initializes the Excel reader and begins streaming 50 records every 3 seconds into the `stream_input/` directory.
2.  **Terminal 2 (Start Spark)**:
    ```bash
    python pyspark_pipeline.py
    ```
    You'll see Spark start up and display the rolling 2-minute averages. Once patient `P003` has two consecutive windows above 100 bpm, the console will print out the clinical alert.

## Design Choices & Technical Details

### Why Tumbling Windows?
I decided to use a **2-minute Tumbling Window** instead of a sliding window. Here's why:
In a sliding window (where the intervals overlap), a single random heart rate spike (e.g., if a patient coughs) would affect multiple overlapping windows. This would trigger a "consecutive window alert" on a single isolated event, which is a false alarm. 
Tumbling windows don't overlap. By checking if the average is above 100 bpm in two consecutive tumbling windows, I'm ensuring the heart rate has been elevated for at least 4 minutes. This represents a true clinical issue, not just sensor noise.

### Stateful Operations in the Pipeline
Stateful operations are required at three key stages:
1.  **Window Aggregations**: Spark has to maintain the sum and count of heart rates for each patient/window in its State Store across micro-batches until the window is closed.
2.  **Consecutive Checks**: The SQL check uses `LAG()` to look back at the previous window's average.
3.  **Watermark Eviction**: To keep the State Store from growing forever and crashing the JVM, I used a watermark (`10 seconds` for this local test, but `5 minutes` in production) and configured Spark to run in **`append` output mode**. Under append mode, Spark writes a window to the sink only after the watermark passes, and immediately cleans that window's state from memory. If I used `complete` mode, Spark would have to keep all windows in memory forever, which defeats the watermark.

### Patient Trajectories
Real patient vitals are continuous. To avoid values jumping around randomly, my generator tracks indices for each patient (`P001` - `P005`) and reads the Kaggle rows sequentially. This keeps the trends realistic and continuous.
