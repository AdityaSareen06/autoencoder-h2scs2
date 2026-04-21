import pandas as pd
import pika
import json
import time
import threading
import numpy as np
import os
from datetime import datetime

MAGIC_DIR = os.environ.get("MAGIC_DIR", r"d:\OneDrive - Aditya Birla Group\Desktop\magic")
RABBITMQ_HOST = os.environ.get("RABBITMQ_HOST", "localhost")

# Global state for current anomaly injections
current_anomalies = {
    'noise': {'active': False, 'sensors': []},
    'spike': {'active': False, 'sensors': [], 'multiplier': 5.0},
    'drift': {'active': False, 'sensors': [], 'increment': 0.05},
    'sensor_off': {'active': False, 'sensors': []}
}
drift_accumulator = 0.0

def command_listener():
    """Listens for commands from the dashboard on a separate thread."""
    global current_anomalies, drift_accumulator
    while True:
        try:
            connection = pika.BlockingConnection(pika.ConnectionParameters(RABBITMQ_HOST))
            channel = connection.channel()
            channel.queue_declare(queue='anomaly_commands')

            def callback(ch, method, properties, body):
                global current_anomalies, drift_accumulator
                command = json.loads(body)
                print(f"\n[*] Received command: {command}")
                
                if 'type' in command:
                    ctype = command['type']
                    if ctype in current_anomalies:
                        current_anomalies[ctype]['active'] = command.get('active', False)
                        current_anomalies[ctype]['sensors'] = command.get('sensors', [])
                        
                        if ctype == 'spike':
                            current_anomalies[ctype]['multiplier'] = command.get('multiplier', 5.0)
                        elif ctype == 'drift':
                            current_anomalies[ctype]['increment'] = command.get('increment', 0.05)
                            # Reset drift accumulator if drift is turned off or sensors change
                            if not command.get('active', False):
                                drift_accumulator = 0.0

            channel.basic_consume(queue='anomaly_commands', on_message_callback=callback, auto_ack=True)
            print(f" [*] Waiting for anomaly commands on {RABBITMQ_HOST}...")
            channel.start_consuming()
        except pika.exceptions.AMQPConnectionError:
            time.sleep(5)

def main():
    global drift_accumulator
    
    print(f"Loading Baseline Data from {MAGIC_DIR}...")
    try:
        data_file = "df_streamable.csv"
        df = pd.read_csv(os.path.join(MAGIC_DIR, "df_streamable.csv"))
        
        # Sort by timestamp to ensure perfectly chronological stream
        df['time_stamp'] = pd.to_datetime(df['time_stamp'])
        df = df.sort_values('time_stamp').drop_duplicates('time_stamp').reset_index(drop=True)
        
        # Ensure timestamp is string for JSON serialization
        df['time_stamp'] = df['time_stamp'].astype(str)
        print(f"Loaded {len(df)} rows of streamable data.")
    except FileNotFoundError:
        print(f"ERROR: {data_file} not found in {MAGIC_DIR}!")
        return
        
    # Connect to RabbitMQ for sending sensor data
    while True:
        try:
            connection = pika.BlockingConnection(pika.ConnectionParameters(RABBITMQ_HOST))
            channel = connection.channel()
            channel.queue_declare(queue='sensor_data')
            print(f" [*] Connected to RabbitMQ at {RABBITMQ_HOST}. Starting Real-Time Data Stream...")
            break
        except pika.exceptions.AMQPConnectionError:
            print(f"Producer: Waiting for RabbitMQ to start on {RABBITMQ_HOST}...")
            time.sleep(5)
            
    # Start command listener in background
    listener_thread = threading.Thread(target=command_listener, daemon=True)
    listener_thread.start()
    
    # Stream continuously (loop file)
    print("Streaming 1 row per second. Press CTRL+C to stop.")
    while True:
        for index, row in df.iterrows():
            row_dict = row.to_dict()
            
            # --- APPLY ANOMALIES INTERACTIVELY ---
            # 1. Noise
            noise_cfg = current_anomalies['noise']
            if noise_cfg['active']:
                for col in noise_cfg['sensors']:
                    if col in row_dict and isinstance(row_dict[col], (int, float)):
                        # Add a very slight proportional 1% jitter
                        row_dict[col] += row_dict[col] * np.random.normal(0, 0.01)
                        
            # 2. Spike
            spike_cfg = current_anomalies['spike']
            if spike_cfg['active']:
                for col in spike_cfg['sensors']:
                    if col in row_dict:
                        row_dict[col] *= spike_cfg['multiplier']
                    
            # 3. Drift
            drift_cfg = current_anomalies['drift']
            if drift_cfg['active']:
                drift_accumulator += drift_cfg['increment']
                for col in drift_cfg['sensors']:
                    if col in row_dict:
                        row_dict[col] += drift_accumulator
                    
            # 4. Sensor Off (Zero Out)
            off_cfg = current_anomalies['sensor_off']
            if off_cfg['active']:
                for col in off_cfg['sensors']:
                    if col in row_dict:
                        row_dict[col] = 0.0
                    active_flag = f"{col}_active"
                    if active_flag in row_dict:
                        row_dict[active_flag] = 0

            # --- USE REAL-TIME TIMESTAMP ---
            row_dict['time_stamp'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

            # Publish to Message Broker
            message = json.dumps(row_dict)
            channel.basic_publish(exchange='', routing_key='sensor_data', body=message)
            
            active_anoms = [k for k, v in current_anomalies.items() if v['active']]
            status = f"Anomalies: {', '.join(active_anoms)}" if active_anoms else "Normal"
            print(f"Sent: {row_dict['time_stamp']} | Rows: {index}/{len(df)} | {status}", end='\r')
            
            time.sleep(1) # Send 1 row per second live stream

if __name__ == '__main__':
    main()
