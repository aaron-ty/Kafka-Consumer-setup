import os
import json
import requests
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
import time

"""# File path to data.json
kafka_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    
    # Construct the full path for data.json
FILE_PATH = os.path.join(kafka_dir, 'data.json')

#FILE_PATH = "../data.json"  # Adjust the path as per your setup
API_URL = "http://127.0.0.1:8001/email-manager/account/"

# Path to store the processed unique codes persistently
PROCESSED_CODES_FILE = os.path.join(kafka_dir, 'kafka_consumer/processed_codes.json')
#PROCESSED_CODES_FILE = "processed_codes.json"

# Load previously processed unique_codes
def load_processed_codes():
    if os.path.exists(PROCESSED_CODES_FILE):
        with open(PROCESSED_CODES_FILE, "r") as file:
            return set(json.load(file))
    return set()

# Save the updated processed unique_codes
def save_processed_codes(codes):
    with open(PROCESSED_CODES_FILE, "w") as file:
        json.dump(list(codes), file)

# Function to load JSON data from file
def load_json(file_path):
    if os.path.exists(file_path):
        with open(file_path, "r") as file:
            return json.load(file)
    print(f"File not found: {file_path}")
    return []

# Function to check for new entries in data.json and send POST requests
def check_and_send_updates():
    processed_codes = load_processed_codes()  # Load the processed codes

    data = load_json(FILE_PATH)
    if not data:
        print("No data to process.")
        return

    for entry in data:
        unique_code = entry.get("unique_code")

        if not unique_code:
            print("Skipping entry without unique_code.")
            continue

        # Send POST request only if this unique_code has not been processed before
        if unique_code in processed_codes:
            print(f"Skipping already processed unique_code: {unique_code}")
            continue

        payload = {"unique_code": unique_code}
        headers = {
            "Authorization": f"Bearer eyJhbGciOiJIUzI1NiIsIeosjshwtrwiw0didkwuqt527hwe7whsi",
            "Content-Type": "application/json",
        }

        try:
            response = requests.post(API_URL, json=payload, headers=headers)
            response_data = response.json()

            if response.status_code == 201:
                print(f"Success: {response_data}")
                processed_codes.add(unique_code)  # Add to the set of processed codes
                save_processed_codes(processed_codes)  # Save the updated list
            elif response.status_code == 400:
                print(f"Validation error for unique_code {unique_code}: {response_data}")
            else:
                print(f"Unexpected Response [{response.status_code}]: {response.text}")
        except requests.RequestException as e:
            print(f"Request failed for unique_code {unique_code}: {e}")

# Watchdog event handler for monitoring changes in the data.json file
class FileChangeHandler(FileSystemEventHandler):
    def on_modified(self, event):
        if event.src_path.endswith("data.json"):
            print("Detected change in data.json. Checking for updates...")
            check_and_send_updates()

# Function to start the observer for monitoring changes
def start_observing():
    file_path = os.path.abspath(FILE_PATH)
    directory = os.path.dirname(file_path)

    event_handler = FileChangeHandler()
    observer = Observer()
    observer.schedule(event_handler, directory, recursive=False)

    try:
        print(f"Watching {file_path} for changes...")
        observer.start()
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopping observer.")
        observer.stop()
    observer.join()

if __name__ == "__main__":
    start_observing()"""
    
import os
import json
import requests
import hashlib
import time
from concurrent.futures import ThreadPoolExecutor
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler

# File Paths
kafka_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FILE_PATH = os.path.join(kafka_dir, 'data.json')
PROCESSED_CODES_FILE = os.path.join(kafka_dir, 'kafka_consumer/processed_codes.json')
API_URL = "http://127.0.0.1:8001/email-manager/account/"

# API Headers (Consider getting tokens dynamically instead of hardcoding)
HEADERS = {
    "Authorization": "Bearer Ask for the correct main JWTkey from admin"
}

# Caching variables
processed_codes = set()  # In-memory storage
last_file_hash = None  # To track file changes


def load_processed_codes():
    """Load previously processed unique codes from JSON."""
    global processed_codes
    try:
        if os.path.exists(PROCESSED_CODES_FILE):
            with open(PROCESSED_CODES_FILE, "r") as file:
                processed_codes = set(json.load(file))
    except (json.JSONDecodeError, IOError) as e:
        print(f"Error loading processed codes: {e}")
        processed_codes = set()


def save_processed_codes():
    """Save processed unique codes to file."""
    try:
        with open(PROCESSED_CODES_FILE, "w") as file:
            json.dump(list(processed_codes), file)
    except IOError as e:
        print(f"Error saving processed codes: {e}")


def get_file_hash():
    """Generate a hash of the file contents to detect changes."""
    if not os.path.exists(FILE_PATH):
        return None
    with open(FILE_PATH, "rb") as f:
        return hashlib.md5(f.read()).hexdigest()


def load_json():
    """Load JSON data from file."""
    try:
        if os.path.exists(FILE_PATH):
            with open(FILE_PATH, "r") as file:
                return json.load(file)
    except (json.JSONDecodeError, IOError) as e:
        print(f"Error reading JSON file: {e}")
    return []


def send_request(entry):
    """Send API request for a single entry."""
    unique_code = entry.get("unique_code")
    if not unique_code:
        return f"Skipping entry without unique_code."

    if unique_code in processed_codes:
        return f"Skipping already processed unique_code: {unique_code}"

    payload = {"unique_code": unique_code}
    
    try:
        response = requests.post(API_URL, json=payload, headers=HEADERS)
        response_data = response.json()

        if response.status_code == 201:
            processed_codes.add(unique_code)
            return f"Success: {response_data}"
        elif response.status_code == 400:
            return f"Validation error for {unique_code}: {response_data}"
        else:
            return f"Unexpected Response [{response.status_code}]: {response.text}"
    except requests.RequestException as e:
        return f"Request failed for {unique_code}: {e}"


def check_and_send_updates():
    """Check for new entries and send API requests."""
    global last_file_hash

    new_hash = get_file_hash()
    if new_hash == last_file_hash:
        print("No changes detected in data.json.")
        return  # Skip processing if file hasn't changed

    last_file_hash = new_hash
    data = load_json()
    if not data:
        print("No data to process.")
        return

    with ThreadPoolExecutor(max_workers=5) as executor:
        results = executor.map(send_request, data)

    for result in results:
        print(result)

    save_processed_codes()  # Save processed codes after all requests


class FileChangeHandler(FileSystemEventHandler):
    """Watchdog event handler for monitoring data.json changes."""

    def on_modified(self, event):
        if event.src_path.endswith("data.json"):
            print("Detected change in data.json. Checking for updates...")
            check_and_send_updates()


def start_observing():
    """Start file observer for changes."""
    file_path = os.path.abspath(FILE_PATH)
    directory = os.path.dirname(file_path)

    event_handler = FileChangeHandler()
    observer = Observer()
    observer.schedule(event_handler, directory, recursive=False)

    try:
        print(f"Watching {file_path} for changes...")
        observer.start()
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Stopping observer.")
        observer.stop()
    observer.join()


if __name__ == "__main__":
    load_processed_codes()  # Load processed codes at startup
    start_observing()  # Start the observer
