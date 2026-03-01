import firebase_admin
from firebase_admin import credentials, firestore
import pandas as pd
from tqdm import tqdm
from concurrent.futures import ThreadPoolExecutor
from threading import Lock
import time
import random

# Initialize Firebase Firestore
cred = credentials.Certificate('firebase/project-harmonize-4a582-firebase-adminsdk-hy92t-a5be8ace6e.json')  # Path to Firebase service account key
firebase_admin.initialize_app(cred)

db = firestore.client()

# Dataset name
DATASET_NAME = "amitanshjoshi/spotify-1million-tracks"

# Directory to store the dataset
DATA_DIR = "data"

# Destination directory for the specific dataset
DESTINATION_DIR = f"{DATA_DIR}/{DATASET_NAME}"

# Directory containing the CSV file
CSV_FILE = f"{DESTINATION_DIR}/cleaned_music_data.csv"

# Print the source file
print(f"Source File: {CSV_FILE}")

# Function to upload a row to Firestore with exponential backoff
def upload_to_firestore(row, progress_lock, progress_counter):
    yt_id = row['yt_id']
    
    # Define the document structure
    doc_data = {
        'artist_name': row['artist_name'],
        'track_name': row['track_name'],
        'track_id': row['track_id'],
        'popularity': row['popularity'],
        'year': row['year'],
        'genre': row['genre'],
        'danceability': row['danceability'],
        'energy': row['energy'],
        'key': row['key'],
        'loudness': row['loudness'],
        'mode': row['mode'],
        'speechiness': row['speechiness'],
        'acousticness': row['acousticness'],
        'instrumentalness': row['instrumentalness'],
        'liveness': row['liveness'],
        'valence': row['valence'],
        'tempo': row['tempo'],
        'duration_ms': row['duration_ms'],
        'time_signature': row['time_signature'],
        'yt_thumbnail': row['yt_thumbnail'],
        'yt_view_count': row['yt_view_count']
    }

    # Retry logic with exponential backoff
    for attempt in range(5):
        try:
            db.collection('songs').document(yt_id).set(doc_data)
            # Update the progress bar
            with progress_lock:
                progress_counter[0] += 1
                if progress_counter[0] % 1000 == 0:  # Update every 10 uploads for performance
                    tqdm.write(f"Uploaded {progress_counter[0]} rows")
            break  # Exit loop if successful
        except Exception as e:
            if "429" in str(e):  # Check for quota exceeded error
                wait_time = (2 ** attempt) + random.uniform(0, 1)  # Exponential backoff
                tqdm.write(f"Quota exceeded. Waiting for {wait_time:.2f} seconds before retrying...")
                time.sleep(wait_time)
            else:
                print(f"Failed to upload {yt_id}: {e}")
                break  # Exit loop for other exceptions

# Function to upload a batch of rows to Firestore
def upload_batch_to_firestore(batch, progress_lock, progress_counter):
    # Use tqdm to display progress bar for the batch upload
    for _, row in tqdm(batch.iterrows(), total=batch.shape[0], desc="Uploading rows in batch"):
        upload_to_firestore(row, progress_lock, progress_counter)

# Function to upload the entire dataset using threads and batch processing
def upload_dataset_to_firestore(dataset_path, batch_size=1000):
    # Load the dataset
    music_data = pd.read_csv(dataset_path)

    # Calculate total batches
    total_batches = (len(music_data) + batch_size - 1) // batch_size  # Ceiling division

    # Initialize progress tracking
    progress_counter = [0]  # Shared counter to track uploaded rows
    progress_lock = Lock()  # Lock for thread-safe updates

    # Use ThreadPoolExecutor for concurrent uploads
    with ThreadPoolExecutor() as executor:
        futures = []
        
        # Use tqdm to display progress bar for batch uploads
        for i in range(total_batches):
            start = i * batch_size
            end = min(start + batch_size, len(music_data))
            batch = music_data.iloc[start:end]  # Get the batch
            
            # Submit the batch for uploading and track the future
            futures.append(executor.submit(upload_batch_to_firestore, batch, progress_lock, progress_counter))
        
        # Wait for all futures to complete and show progress for each batch completion
        for future in tqdm(futures, desc="Finalizing uploads", total=len(futures), unit="future"):
            future.result()
            # Indicate batch completion
            with progress_lock:
                tqdm.write(f"Completed uploading batch {futures.index(future) + 1}/{len(futures)}")
    
    print(f"Finished uploading {progress_counter[0]} rows to Firestore.")

# Upload the clean music dataset to Firestore
upload_dataset_to_firestore(CSV_FILE, 1000)
