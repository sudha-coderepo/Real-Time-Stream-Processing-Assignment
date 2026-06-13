import os
import csv
import pandas as pd
import random
import time
from datetime import datetime, timedelta

# Define paths relative to script location
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STREAM_DIR = os.path.join(BASE_DIR, "stream_input")
EXCEL_FILE = os.path.join(BASE_DIR, "patients_data_with_alerts.xlsx")
CSV_CONVERTED_FILE = os.path.join(BASE_DIR, "patients_data_with_alerts.csv")

PATIENTS = ["P001", "P002", "P003", "P004", "P005"]

def convert_excel_to_csv():
    """
    Converts the downloaded Kaggle Excel dataset to a clean CSV format.
    Also sanitizes the column names for PySpark readability.
    """
    if not os.path.exists(EXCEL_FILE):
        raise FileNotFoundError(f"Kaggle Excel dataset not found at: {EXCEL_FILE}")
        
    print(f"Reading downloaded Kaggle Excel dataset from: {EXCEL_FILE}")
    df = pd.read_excel(EXCEL_FILE)
    
    # Rename columns to standardized snake_case to match Spark schema requirements
    # Especially sanitizing degree symbols in temperature column
    df.columns = [
        "patient_number", "heart_rate", "spo2", "systolic_bp", "diastolic_bp", 
        "body_temp", "fall_detection", "predicted_disease", "data_accuracy",
        "heart_rate_alert", "spo2_alert", "blood_pressure_alert", "temp_alert"
    ]
    
    df.to_csv(CSV_CONVERTED_FILE, index=False)
    print(f"Converted Excel to CSV format and saved at: {CSV_CONVERTED_FILE}")
    return df

def simulate_stream_from_kaggle(df, batch_size=50, interval_seconds=3, duration_minutes=5):
    """
    Simulates real-time streaming data driven by the actual Kaggle dataset.
    Reads records sequentially for each patient from 'Normal' and 'High' pools
    to preserve temporal coherence and represent realistic vital sign trajectories.
    Injects a sustained elevated heart rate anomaly for patient P003 to test consecutive windows.
    """
    os.makedirs(STREAM_DIR, exist_ok=True)
    print(f"\nStarting Kaggle-driven stream simulation writing to: {STREAM_DIR}")
    print("Writing files. Press Ctrl+C to stop.")
    
    # Clear directory of any previous batch files
    for f in os.listdir(STREAM_DIR):
        if f.endswith(".csv"):
            try:
                os.remove(os.path.join(STREAM_DIR, f))
            except OSError:
                pass

    # Create Normal and High pools for Heart Rate based on Kaggle data
    normal_pool = df[df["heart_rate_alert"].str.lower() == "normal"].to_dict("records")
    high_pool = df[df["heart_rate_alert"].str.lower() == "high"].to_dict("records")
    
    if not normal_pool or not high_pool:
        # Fallback if text format differs
        normal_pool = df[df["heart_rate"] <= 100].to_dict("records")
        high_pool = df[df["heart_rate"] > 100].to_dict("records")
        
    print(f"Pool statistics: Normal heart rate records = {len(normal_pool)}, High heart rate records = {len(high_pool)}")

    # Initialize sequential read pointers for each patient to preserve vital sign trajectories
    patient_pointers = {
        p: {
            "normal_idx": random.randint(0, max(0, len(normal_pool) - 1000)),
            "high_idx": random.randint(0, max(0, len(high_pool) - 1000))
        } for p in PATIENTS
    }

    start_time = datetime.now()
    end_time = start_time + timedelta(minutes=duration_minutes)
    
    headers = [
        "timestamp", "patient_id", "heart_rate", "spo2", "systolic_bp", "diastolic_bp", "body_temp", 
        "fall_detection", "predicted_disease", "data_accuracy", "heart_rate_alert", "spo2_alert", 
        "blood_pressure_alert", "temp_alert"
    ]
    
    batch_num = 1
    anomaly_start = start_time + timedelta(seconds=10)
    
    try:
        while datetime.now() < end_time:
            batch_time = datetime.now()
            batch_filename = os.path.join(STREAM_DIR, f"batch_{batch_num:04d}.csv")
            
            rows = []
            inject_anomaly = datetime.now() > anomaly_start
            
            for i in range(batch_size):
                # Rotate through patients to distribute readings evenly
                patient_id = PATIENTS[i % len(PATIENTS)]
                pointers = patient_pointers[patient_id]
                
                # Fetch sequential records instead of random choices to maintain trajectory coherence
                if patient_id == "P003" and inject_anomaly:
                    record = high_pool[pointers["high_idx"]]
                    pointers["high_idx"] = (pointers["high_idx"] + 1) % len(high_pool)
                else:
                    record = normal_pool[pointers["normal_idx"]]
                    pointers["normal_idx"] = (pointers["normal_idx"] + 1) % len(normal_pool)
                
                # Distribute timestamps evenly within the file writing interval
                ts = batch_time + timedelta(milliseconds=i * (interval_seconds * 1000 // batch_size))
                
                rows.append([
                    ts.strftime("%Y-%m-%d %H:%M:%S"),
                    patient_id,
                    record["heart_rate"],
                    record["spo2"],
                    record["systolic_bp"],
                    record["diastolic_bp"],
                    record["body_temp"],
                    record["fall_detection"],
                    record["predicted_disease"],
                    record["data_accuracy"],
                    record["heart_rate_alert"],
                    record["spo2_alert"],
                    record["blood_pressure_alert"],
                    record["temp_alert"]
                ])
            
            with open(batch_filename, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow(headers)
                writer.writerows(rows)
                
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Wrote {batch_filename} (anomaly active for P003: {inject_anomaly})")
            batch_num += 1
            time.sleep(interval_seconds)
            
    except KeyboardInterrupt:
        print("\nStream simulation stopped by user.")
    
    print("Stream simulation completed.")

if __name__ == "__main__":
    try:
        # Load and convert Excel dataset
        kaggle_df = convert_excel_to_csv()
        
        # Start streaming simulation
        simulate_stream_from_kaggle(kaggle_df, duration_minutes=5)
        
    except Exception as e:
        print(f"Error executing data simulation: {e}")
