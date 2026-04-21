import pandas as pd
import os

print("Loading df_clean...")
df = pd.read_csv(r"d:\OneDrive - Aditya Birla Group\Desktop\magic\df_clean.csv")
df['time_stamp'] = pd.to_datetime(df['time_stamp'])
df = df.sort_values('time_stamp').reset_index(drop=True)

time_diffs = df['time_stamp'].diff()
is_new_session = time_diffs > pd.Timedelta(minutes=5)
df['session_id'] = is_new_session.cumsum()

# Find the biggest session
session_sizes = df.groupby('session_id').size()
biggest_session_id = session_sizes.idxmax()
biggest_size = session_sizes.max()

print(f"Biggest continuous session has {biggest_size} rows!")

df_stream = df[df['session_id'] == biggest_session_id].drop(columns=['session_id'])
df_stream.to_csv(r"d:\OneDrive - Aditya Birla Group\Desktop\magic\df_streamable.csv", index=False)
print("Saved to df_streamable.csv")
