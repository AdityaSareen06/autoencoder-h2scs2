import streamlit as st
import pika
import json
import threading
import pandas as pd
import time
import collections
import os

RABBITMQ_HOST = os.environ.get("RABBITMQ_HOST", "localhost")

st.set_page_config(page_title="Live Anomaly Detection", layout="wide")

# Persistent queue for stream results
@st.cache_resource
def get_data_store():
    return collections.deque(maxlen=200)

data_store = get_data_store()

@st.cache_resource
def start_rabbitmq_consumer():
    def rabbitmq_thread():
        while True:
            try:
                connection = pika.BlockingConnection(pika.ConnectionParameters(RABBITMQ_HOST))
                channel = connection.channel()
                channel.queue_declare(queue='inference_results')
                print(f"Dashboard connected to inference queue at {RABBITMQ_HOST}.")
                break
            except Exception:
                time.sleep(2)
                
        def callback(ch, method, properties, body):
            data = json.loads(body)
            data_store.append(data)

        channel.basic_consume(queue='inference_results', on_message_callback=callback, auto_ack=True)
        channel.start_consuming()

    t = threading.Thread(target=rabbitmq_thread, daemon=True)
    t.start()
    return t

# Ensure the thread is started
start_rabbitmq_consumer()

def send_command(command_type, is_active, sensors=None, multiplier=5.0, increment=0.05):
    try:
        connection = pika.BlockingConnection(pika.ConnectionParameters(RABBITMQ_HOST))
        channel = connection.channel()
        channel.queue_declare(queue='anomaly_commands')
        msg = {
            'type': command_type, 
            'active': is_active, 
            'sensors': sensors or [],
            'multiplier': multiplier,
            'increment': increment
        }
        channel.basic_publish(exchange='', routing_key='anomaly_commands', body=json.dumps(msg))
        connection.close()
    except Exception as e:
        st.error(f"Failed to send command to RabbitMQ at {RABBITMQ_HOST}: {e}")

st.title("Real-Time Hybrid Autoencoder Anomaly Detection")

# --- UI Controls ---
st.sidebar.header("Anomaly Injections")
st.sidebar.markdown("Configure and inject synthetic errors.")

# Load feature columns (cached)
@st.cache_resource
def get_features():
    MAGIC_DIR = os.environ.get("MAGIC_DIR", r"d:\OneDrive - Aditya Birla Group\Desktop\magic")
    df = pd.read_csv(os.path.join(MAGIC_DIR, "df_streamable.csv"), nrows=1)
    # Filter for numeric columns only, excluding '_active' flags and time_stamp
    cols = [c for c in df.columns if c not in ['time_stamp'] and '_active' not in c]
    return cols

all_features = get_features()

# 1. Noise
st.sidebar.subheader("1. Gaussian Noise")
noise_sensors = st.sidebar.multiselect("Select Sensors for Noise", all_features, key="noise_sel")
if st.sidebar.button("Update Noise"):
    send_command('noise', len(noise_sensors) > 0, sensors=noise_sensors)

st.sidebar.markdown("---")

# 2. Spike
st.sidebar.subheader("2. Multivariate Spike")
spike_sensors = st.sidebar.multiselect("Select Sensors for Spike", all_features, key="spike_sel")
spike_mult = st.sidebar.number_input("Spike Multiplier", min_value=1.0, max_value=50.0, value=5.0, step=1.0)
if st.sidebar.button("Update Spike"):
    send_command('spike', len(spike_sensors) > 0, sensors=spike_sensors, multiplier=spike_mult)

st.sidebar.markdown("---")

# 3. Drift
st.sidebar.subheader("3. Multivariate Drift")
drift_sensors = st.sidebar.multiselect("Select Sensors for Drift", all_features, key="drift_sel")
drift_inc = st.sidebar.number_input("Drift Increment", min_value=0.01, max_value=1.0, value=0.05, step=0.01)
if st.sidebar.button("Update Drift"):
    send_command('drift', len(drift_sensors) > 0, sensors=drift_sensors, increment=drift_inc)

st.sidebar.markdown("---")
st.sidebar.markdown("### Targeted Sensor Failure (Zero Out)")
sensor_options = {feat: feat for feat in all_features}

def handle_sensor_fail():
    val = st.session_state.sensor_fail_select
    if val == "None":
        send_command("sensor_off", False, sensors=[])
    else:
        send_command("sensor_off", True, sensors=[val])

st.sidebar.selectbox(
    "Select a sensor to turn OFF", 
    ["None"] + list(sensor_options.keys()), 
    key="sensor_fail_select", 
    on_change=handle_sensor_fail
)

# --- Main Dashboard ---
placeholder = st.empty()

with placeholder.container():
    current_data = list(data_store)
    
    if not current_data:
        st.warning(f"Waiting for inference results on {RABBITMQ_HOST}... Ensure generator and inference are running and warmly up.")
    else:
        df = pd.DataFrame(current_data)
        try:
            # Parse timestamps and sort to ensure a clean line
            df['time_stamp'] = pd.to_datetime(df['time_stamp'])
            df = df.sort_values('time_stamp')
            
            # Use a window of the last 100 points for the chart to keep it moving clearly
            plot_df = df.tail(100).copy()
            latest = plot_df.iloc[-1]
            
            # --- Status Header ---
            col_stat1, col_stat2 = st.columns([3, 1])
            with col_stat1:
                if latest['is_anomaly']:
                    st.error(f"🚨 ANOMALY DETECTED! MSE: {latest['mse']:.4f} > Threshold: {latest['threshold']:.4f}")
                else:
                    st.success(f"✅ System Normal. MSE: {latest['mse']:.4f} (Threshold: {latest['threshold']:.4f})")
            with col_stat2:
                st.metric("Last Update", latest['time_stamp'].strftime('%H:%M:%S'))

            # --- Multi-Dimensional Charts ---
            tab1, tab2 = st.tabs(["AI Metric (MSE)", "Raw Sensor Pressures"])
            
            with tab1:
                st.subheader("Autoencoder Reconstruction Error (MSE)")
                chart_df = plot_df.set_index('time_stamp')[['mse']].copy()
                chart_df['threshold'] = latest['threshold']
                st.line_chart(chart_df, color=["#FF4B4B", "#000000"]) 
            
            with tab2:
                st.subheader("Live Pressure Readings (Ring 1-4)")
                pressure_cols = [
                    '1st Ring Head Pressure(kg/cm2)_A',
                    '2nd Ring Head Pressure(kg/cm2)_A',
                    '3rd Ring Head Pressure(kg/cm2)_A',
                    '4th Ring Head Pressure(kg/cm2)_A'
                ]
                pressure_data = []
                for _, r in plot_df.iterrows():
                    raw = r.get('raw_data', {})
                    if isinstance(raw, dict):
                        pressure_data.append({
                            'time_stamp': r['time_stamp'],
                            **{k: raw.get(k, 0) for k in pressure_cols if k in raw}
                        })
                
                if pressure_data:
                    pdf = pd.DataFrame(pressure_data).set_index('time_stamp')
                    st.line_chart(pdf)

            # --- Anomaly Attribution (DRY: Below Line Charts) ---
            st.markdown("---")
            st.subheader("Anomaly Attribution: Variable Contribution (MSE per Feature)")
            f_errors = latest.get('feature_errors', {})
            if f_errors:
                import plotly.express as px
                # Create DataFrame for Plotly
                err_df = pd.DataFrame(list(f_errors.items()), columns=['Variable', 'Reconstruction Error'])
                err_df = err_df.sort_values('Reconstruction Error', ascending=True)
                
                # Plotly Horizontal Bar Chart
                fig = px.bar(
                    err_df, 
                    x='Reconstruction Error', 
                    y='Variable', 
                    orientation='h',
                    color='Reconstruction Error',
                    color_continuous_scale='Reds',
                    template='plotly_white',
                    height=400
                )
                fig.update_layout(showlegend=False, margin=dict(l=0, r=0, t=30, b=0))
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.info("Feature error data not available yet. Waiting for inference...")

            st.write("Latest Inference Log (Last 10 rows):")
            display_cols = [c for c in ['time_stamp', 'mse', 'threshold', 'is_anomaly'] if c in plot_df.columns]
            st.dataframe(plot_df[display_cols].tail(10), use_container_width=True)
            
            # --- Detailed Raw Data ---
            with st.expander("View Full Raw Sensor Payload"):
                latest_raw = latest.get('raw_data', None)
                if pd.notna(latest_raw) and isinstance(latest_raw, dict):
                    raw_copy = latest_raw.copy()
                    # Remove timestamp from the table as it's already shown
                    if 'time_stamp' in raw_copy: del raw_copy['time_stamp']
                    raw_metrics_df = pd.DataFrame(list(raw_copy.items()), columns=['Parameter', 'Current Value'])
                    st.dataframe(raw_metrics_df, height=300, use_container_width=True)
        
        except Exception as e:
            st.error(f"Error processing data for visualization: {e}")

# Auto refresh using streamlit's modern way
time.sleep(1.0)
st.rerun()
