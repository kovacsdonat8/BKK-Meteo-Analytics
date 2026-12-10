import os
import shutil
import zipfile
from datetime import datetime
from zoneinfo import ZoneInfo
import requests
import pandas as pd

# Paths
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_DIR = os.path.join(BASE_DIR, "raw_data")
GTFS_DIR = os.path.join(RAW_DIR, "gtfs")
ARCHIVE_DIR = os.path.join(RAW_DIR, "archive")
os.makedirs(GTFS_DIR, exist_ok=True)
os.makedirs(ARCHIVE_DIR, exist_ok=True)

timestamp_str = datetime.now(tz=ZoneInfo("Europe/Budapest")).strftime("%Y%m%d_%H%M%S")

# 1. Download and extract BKK Static GTFS
GTFS_URL = "https://go.bkk.hu/api/static/v1/public-gtfs/budapest_gtfs.zip"
ZIP_PATH = os.path.join(GTFS_DIR, "budapest_gtfs.zip")

print("Downloading BKK GTFS dataset (~65 MB)...")
resp = requests.get(GTFS_URL, stream=True, timeout=60)
resp.raise_for_status()
with open(ZIP_PATH, "wb") as f:
    for chunk in resp.iter_content(chunk_size=8192):
        f.write(chunk)

gtfs_archive_path = os.path.join(ARCHIVE_DIR, f"budapest_gtfs_{timestamp_str}.zip")
shutil.copy2(ZIP_PATH, gtfs_archive_path)
print(f"Archived GTFS snapshot: {gtfs_archive_path}")

print("Extracting core GTFS files...")
needed_files = ["routes.txt", "stops.txt", "trips.txt", "stop_times.txt"]
with zipfile.ZipFile(ZIP_PATH, "r") as z:
    for fname in needed_files:
        if fname in z.namelist():
            z.extract(fname, GTFS_DIR)
            print(f"  Extracted: {fname}")

# 2. Generate KSH / Budapest 23-district reference CSV (density in ppl/km2 & centroid coords)
districts_data = [
    ("I", 6800, 1.35, 47.496, 19.036),
    ("II", 2380, 1.05, 47.529, 18.993),
    ("III", 3140, 1.10, 47.561, 19.042),
    ("IV", 5010, 1.15, 47.571, 19.093),
    ("V", 8500, 1.50, 47.499, 19.051),
    ("VI", 14900, 1.45, 47.506, 19.064),
    ("VII", 23400, 1.50, 47.500, 19.073),
    ("VIII", 10200, 1.40, 47.490, 19.080),
    ("IX", 4750, 1.25, 47.475, 19.084),
    ("X", 2320, 1.10, 47.482, 19.146),
    ("XI", 4220, 1.30, 47.466, 19.026),
    ("XII", 2140, 1.05, 47.496, 18.994),
    ("XIII", 9100, 1.35, 47.530, 19.068),
    ("XIV", 6550, 1.30, 47.515, 19.112),
    ("XV", 2860, 1.05, 47.562, 19.129),
    ("XVI", 2180, 0.95, 47.519, 19.188),
    ("XVII", 1550, 0.90, 47.482, 19.259),
    ("XVIII", 2580, 1.00, 47.436, 19.193),
    ("XIX", 5990, 1.15, 47.452, 19.142),
    ("XX", 5180, 1.10, 47.438, 19.112),
    ("XXI", 2750, 1.00, 47.419, 19.070),
    ("XXII", 1650, 0.95, 47.417, 19.022),
    ("XXIII", 560, 0.85, 47.397, 19.128),
]

df = pd.DataFrame(
    districts_data,
    columns=["kerulet", "nepsuruseg", "forgalmi_suly", "center_lat", "center_lon"],
)
csv_path = os.path.join(RAW_DIR, "budapest_keruletek.csv")
df.to_csv(csv_path, index=False, encoding="utf-8")
csv_archive_path = os.path.join(ARCHIVE_DIR, f"budapest_keruletek_{timestamp_str}.csv")
shutil.copy2(csv_path, csv_archive_path)
print(f"Saved district dataset: {csv_path} (archived: {csv_archive_path})")
print("Done!")