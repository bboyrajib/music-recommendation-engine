import os
import pandas as pd
import concurrent.futures
import yt_dlp as youtube_dl
from tqdm import tqdm
import time
import random

# Dataset name
DATASET_NAME = "amitanshjoshi/spotify-1million-tracks"

# Directory to store the dataset
DATA_DIR = "data"

# Destination directory for the specific dataset
DESTINATION_DIR = f"{DATA_DIR}/{DATASET_NAME}"

# Print the destination directory
print(f"Destination Directory: {DESTINATION_DIR}")

# Define batch size and other constants
batch_size = 1000  # Adjust based on your preference
# Create an output directory for batches if it doesn't exist
output_dir = f"{DESTINATION_DIR}/batches_ytsr"
os.makedirs(output_dir, exist_ok=True)

def get_youtube_info(track_name, artist_name, retries=3):
    time.sleep(3)  # Wait for 1 second between requests
    search_query = f"{track_name} {artist_name}"

    ydl_opts = {
        'format': 'bestaudio/best',
        'noplaylist': True,
        'quiet': True,
        'extract_flat': True,
    }

    with youtube_dl.YoutubeDL(ydl_opts) as ydl:
        for attempt in range(retries):
            try:
                info = ydl.extract_info(f"ytsearch:{search_query}", download=False)
                if 'entries' in info and len(info['entries']) > 0:
                    video_id = info['entries'][0]['id']
                    thumbnails = info['entries'][0]['thumbnails'][-1]['url']
                    view_count = info['entries'][0].get('view_count', 0)  # Default to 0 if not available
                    return video_id, thumbnails, view_count
                else:
                    print(f"No entries found for '{search_query}'.")
                    return None, None, None
            
            except youtube_dl.utils.DownloadError as e:
                if 'SSL' in str(e) or 'handshake' in str(e):
                    wait_time = 5  # Increase wait time for SSL issues
                    print(f"SSL handshake timeout for {track_name}. Retrying in {wait_time:.2f} seconds...")
                    time.sleep(wait_time)
                elif '429' in str(e):
                    wait_time = 10  # Wait longer for rate limits
                    print(f"Rate limit error for {track_name}. Retrying in {wait_time:.2f} seconds...")
                    time.sleep(wait_time)
                elif attempt < retries - 1:
                    wait_time = (2 ** attempt) + random.uniform(0, 1)  # Exponential backoff
                    print(f"Error for {track_name}: {e}. Retrying in {wait_time:.2f} seconds...")
                    time.sleep(wait_time)
                else:
                    print(f"Failed to retrieve YouTube info after {retries} attempts for {track_name} by {artist_name}.")
                    return None, None, None

# Define a function to process each batch
def process_batch(batch_number, start, end, batch_data):
    try:
        print(f"Processing batch {batch_number} with records {start} to {end - 1}...")

        # Initialize lists to hold the results
        yt_ids = []
        yt_thumbnails = []
        yt_view_counts = []

        # Initialize tqdm for the current batch
        with tqdm(total=len(batch_data), desc=f'Batch {batch_number}', leave=False) as pbar:
            with concurrent.futures.ThreadPoolExecutor() as thread_executor:
                youtube_futures = {
                    thread_executor.submit(get_youtube_info, row['track_name'], row['artist_name']): idx
                    for idx, row in batch_data.iterrows()
                }

                for future in concurrent.futures.as_completed(youtube_futures):
                    idx = youtube_futures[future]
                    try:
                        yt_id, thumbnail, view_count = future.result()
                        
                        # Update the batch data directly at the correct index
                        batch_data.at[idx, 'yt_id'] = yt_id
                        batch_data.at[idx, 'yt_thumbnail'] = thumbnail
                        batch_data.at[idx, 'yt_view_count'] = view_count

                    except Exception as e:
                        print(f"Error retrieving YouTube info for index {idx}: {e}")
                    pbar.update(1)  # Update the progress bar for each completed future

        # Save the processed batch to a CSV file
        batch_file_path = os.path.join(output_dir, f'music_data_batch_missed_{batch_number}.csv')
        batch_data.to_csv(batch_file_path, index=False)

        print(f'Saved batch {batch_number} (records {start} to {end - 1}) to {batch_file_path}')
    except Exception as e:
        print(f"Error processing batch {batch_number}: {e}")
        raise

# Function to split the data into batches and process in parallel
def process_in_parallel(music_data, batch_size, max_workers=4):
    print(f"Starting to process {len(music_data)} records in batches of {batch_size}...")

    futures = []
    with concurrent.futures.ProcessPoolExecutor(max_workers=max_workers) as executor:
        for batch_number, start in enumerate(range(0, len(music_data), batch_size), start=1):
            end = min(start + batch_size, len(music_data))  # Ensure we don't go out of bounds
            batch_data = music_data.iloc[start:end].copy()

            # Submit each batch to be processed in parallel
            futures.append(executor.submit(process_batch, batch_number, start, end, batch_data))

        # Wait for all batches to finish processing and catch any errors
        for future in concurrent.futures.as_completed(futures):
            try:
                future.result()  # Raises any exceptions caught in the child processes
            except Exception as e:
                print(f"Batch failed: {e}")

    print('All batches processed and saved successfully!')

# Example of how to load your data
if __name__ == '__main__':
    FILENAME = 'spotify_data.csv'
    music_data = pd.read_csv(f"{DESTINATION_DIR}/{FILENAME}")

    # Remove duplicates based on 'track_id'
    music_data_no_dup = music_data.drop_duplicates(subset='track_id', keep='first').reset_index(drop=True)
    
    # Check the shape to confirm the duplicates are removed
    print("Shape of music_data after removing duplicates:", music_data_no_dup.shape)

    # Display first few rows
    print(music_data_no_dup.head())

    # Process data in parallel
    process_in_parallel(music_data_no_dup, batch_size, max_workers=10)  # Adjust max_workers based on your system resources
