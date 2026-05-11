import csv
import time
import os

SOURCE_FILE = '/opt/airflow/data/health_data.csv'
DESTINATION_FOLDER = '/opt/airflow/data/landing_zone/'
STATE_FILE = '/opt/airflow/data/last_row.txt'
BATCH_SIZE = 20  # Adjusted batch size for student data

if not os.path.exists(DESTINATION_FOLDER):
    os.makedirs(DESTINATION_FOLDER)

# Get last processed row
last_row = 0
if os.path.exists(STATE_FILE):
    with open(STATE_FILE, 'r') as f:
        last_row = int(f.read().strip())

with open(SOURCE_FILE, 'r') as f:
    reader = csv.reader(f)
    header = next(reader) 
    
    # Skip to last row
    for _ in range(last_row):
        try:
            next(reader)
        except StopIteration:
            last_row = 0
            f.seek(0)
            next(reader)
            break

    # Extract batch
    data = []
    for _ in range(BATCH_SIZE):
        try:
            data.append(next(reader))
        except StopIteration:
            break

if data:
    timestamp = int(time.time())
    file_name = f"health_batch_{timestamp}.csv"
    with open(os.path.join(DESTINATION_FOLDER, file_name), 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(data)
    
    new_last_row = last_row + len(data)
    with open(STATE_FILE, 'w') as f:
        f.write(str(new_last_row))
    print(f"Success! Created {file_name} (Rows {last_row} to {new_last_row}).")
else:
    print("No more data to process.")