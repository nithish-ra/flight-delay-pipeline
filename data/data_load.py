"""
data/data_load.py
Downloads the Airline Delay Cause dataset from Kaggle using kagglehub.
Run this once before training models.
"""
import kagglehub
import shutil
import os

def download_dataset():
    print("Downloading Airline Delay Cause dataset from Kaggle...")
    path = kagglehub.dataset_download("sriharshaeedala/airline-delay")
    print(f"Dataset downloaded to: {path}")

    # Copy CSV to local data/ directory
    for fname in os.listdir(path):
        if fname.endswith(".csv"):
            src = os.path.join(path, fname)
            dst = os.path.join(os.path.dirname(__file__), "Airline_Delay_Cause.csv")
            shutil.copy(src, dst)
            print(f"Copied {fname} -> {dst}")
            return dst

    print("No CSV found in downloaded dataset.")
    return None

if __name__ == "__main__":
    result = download_dataset()
    if result:
        print(f"Dataset ready at: {result}")
