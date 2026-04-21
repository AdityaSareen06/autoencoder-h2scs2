import sys
import os
import pika
import json
import torch
import joblib
import pandas as pd
import numpy as np
from collections import deque
import time

MAGIC_DIR = os.environ.get("MAGIC_DIR", r"d:\OneDrive - Aditya Birla Group\Desktop\magic")
RABBITMQ_HOST = os.environ.get("RABBITMQ_HOST", "localhost")

# Add parent dir to path to import the model and functions
sys.path.append(MAGIC_DIR)
from hybrid_autoencoder import CNNTransformerAE, create_differential_features, get_feature_columns

# Config
WINDOW_SIZE = 60
THRESHOLD = 0.035
DEVICE = 'cuda' if torch.cuda.is_available() else 'cpu'

# Globals
buffer = deque(maxlen=WINDOW_SIZE)
last_timestamp = None
feature_cols = None
scaler = None
model = None

def init_model():
    global scaler, model, feature_cols
    print("Loading Scaler...")
    scaler_path = os.path.join(MAGIC_DIR, "best_hybrid_autoencoder_scaler.pkl")
    if not os.path.exists(scaler_path):
        print(f"ERROR: Scaler not found at {scaler_path}. Did you run the training script first?")
        sys.exit(1)
    scaler = joblib.load(scaler_path)
    
    print("Configuring Features...")
    df_temp = pd.read_csv(os.path.join(MAGIC_DIR, "df_clean.csv"), nrows=1)
    feature_cols = get_feature_columns(df_temp)
    
    print("Loading PyTorch Model...")
    model = CNNTransformerAE(
        num_features=len(feature_cols), 
        window_size=WINDOW_SIZE, 
        d_model=128, 
        nhead=4, 
        num_layers=2, 
        dropout=0.1
    )
    model_path = os.path.join(MAGIC_DIR, "best_hybrid_autoencoder.pth")
    if not os.path.exists(model_path):
        print(f"ERROR: Model weights not found at {model_path}. Did you run training?")
        sys.exit(1)
        
    model.load_state_dict(torch.load(model_path, map_location=DEVICE))
    model.to(DEVICE)
    model.eval()
    print("Inference Engine Ready.")

def process_message(ch, method, properties, body):
    global last_timestamp, buffer

    row = json.loads(body)
    current_time = pd.to_datetime(row['time_stamp'])
    
    if last_timestamp is not None:
        if (current_time - last_timestamp) > pd.Timedelta(minutes=5):
            print(f"\n[!] Time gap > 5 mins detected {current_time}. Clearing buffer. Warmup Phase started.")
            buffer.clear()
            
    last_timestamp = current_time
    
    df_row = pd.DataFrame([row])
    df_features = create_differential_features(df_row)
    
    scaled_features = scaler.transform(df_features[feature_cols])
    buffer.append(scaled_features[0])
    
    if len(buffer) == WINDOW_SIZE:
        window_tensor = torch.FloatTensor(np.array(buffer)).unsqueeze(0).to(DEVICE)
        
        with torch.no_grad():
            reconstructed = model(window_tensor)
            mse_loss = torch.nn.functional.mse_loss(reconstructed, window_tensor).item()
            
            # Calculate per-feature MSE (squared error averaged across the window)
            # window_tensor shape: (1, window_size, num_features)
            # diff shape: (1, window_size, num_features)
            diff = (reconstructed - window_tensor) ** 2
            per_feature_mse = diff.mean(dim=1).squeeze(0).cpu().numpy()
            feature_errors = {feat: float(err) for feat, err in zip(feature_cols, per_feature_mse)}
            
        is_anomaly = mse_loss > THRESHOLD
        
        result = {
            'time_stamp': str(current_time),
            'mse': mse_loss,
            'threshold': THRESHOLD,
            'is_anomaly': is_anomaly,
            'feature_errors': feature_errors,
            'raw_data': row
        }
        
        ch.basic_publish(exchange='', routing_key='inference_results', body=json.dumps(result))
        
        status = "ANOMALY!" if is_anomaly else "Normal"
        print(f"[{current_time}] MSE: {mse_loss:.5f} | Status: {status}")
    else:
        print(f"[{current_time}] Warming up... Buffer: {len(buffer)}/{WINDOW_SIZE}", end='\r')


def main():
    init_model()
    
    while True:
        try:
            connection = pika.BlockingConnection(pika.ConnectionParameters(RABBITMQ_HOST))
            channel = connection.channel()
            channel.queue_declare(queue='sensor_data')
            channel.queue_declare(queue='inference_results')
            
            print(f" [*] Connecting to RabbitMQ 'sensor_data' queue at {RABBITMQ_HOST}...")
            channel.basic_consume(queue='sensor_data', on_message_callback=process_message, auto_ack=True)
            channel.start_consuming()
        except pika.exceptions.AMQPConnectionError:
            print(f"Inference: Waiting for RabbitMQ to start at {RABBITMQ_HOST}...")
            time.sleep(5)

if __name__ == '__main__':
    main()
