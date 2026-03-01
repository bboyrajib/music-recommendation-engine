import os
import pandas as pd

# Dataset name
DATASET_NAME = "amitanshjoshi/spotify-1million-tracks"

# Directory to store the dataset
DATA_DIR = "data"

# Destination directory for the specific dataset
DESTINATION_DIR = f"{DATA_DIR}/{DATASET_NAME}"

# Print the destination directory
print(f"Destination Directory: {DESTINATION_DIR}")

# Directory containing the batch CSV files
BATCH_DIR = f"{DESTINATION_DIR}/batches"

# Print the destination directory
print(f"Batch Directory: {BATCH_DIR}")

# Function to concatenate all CSV files into one DataFrame
def load_all_batches(batch_dir):
    all_data = []
    batch_files = [os.path.join(batch_dir, f) for f in os.listdir(batch_dir) if f.endswith('.csv')]

    # Load each batch and append to the list
    for batch_file in batch_files:
        batch_data = pd.read_csv(batch_file)
        all_data.append(batch_data)

    # Concatenate all batch data into a single DataFrame
    full_dataset = pd.concat(all_data, ignore_index=True)
    return full_dataset

# Function to check for duplicates in the yt_id column
def find_yt_id_duplicates(full_dataset):
    # Check for duplicate yt_ids
    duplicate_yt_ids = full_dataset[full_dataset.duplicated(subset=['yt_id'], keep=False)]
    
    # Count how many duplicates there are
    num_duplicates = duplicate_yt_ids['yt_id'].nunique()  # Unique duplicate yt_ids
    total_duplicate_entries = len(duplicate_yt_ids)  # Total rows with duplicate yt_ids

    return duplicate_yt_ids, num_duplicates, total_duplicate_entries

# Function to drop duplicate rows based on yt_id
def drop_yt_id_duplicates(full_dataset):
    # Drop duplicates in yt_id, keeping the first occurrence
    cleaned_dataset = full_dataset.drop_duplicates(subset='yt_id', keep='first').reset_index(drop=True)

    # Count the number of rows dropped
    rows_dropped = len(full_dataset) - len(cleaned_dataset)

    return cleaned_dataset, rows_dropped

# Function to save the cleaned dataset back to disk
def save_cleaned_data(cleaned_dataset, output_path):
    cleaned_dataset.to_csv(output_path, index=False)
    print(f"Cleaned dataset saved to {output_path}")

# Main Execution
if __name__ == '__main__':
    # Load all batches
    full_data = load_all_batches(BATCH_DIR)

    #print(full_data.isnull().sum())

    full_data = full_data.dropna().reset_index(drop=True)

    #print(full_data.isnull().sum())

    # Drop duplicates based on yt_id
    cleaned_data, num_rows_dropped = drop_yt_id_duplicates(full_data)

    # Output the results
    print(f"Total number of duplicate rows dropped: {num_rows_dropped}")
    print(f"Shape of cleaned dataset: {cleaned_data.shape}")

    # Optionally save the cleaned dataset to a new file
    OUTPUT_FILE = f"{DESTINATION_DIR}/cleaned_music_data.csv"
    save_cleaned_data(cleaned_data, OUTPUT_FILE)