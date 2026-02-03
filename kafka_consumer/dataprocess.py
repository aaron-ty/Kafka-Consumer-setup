import json
import os

def update_json_entry_(data_json, filename_o='data.json'):
    kafka_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    
    # Construct the full path for data.json
    filename = os.path.join(kafka_dir, filename_o)
    
    unique_code = data_json.get("unique_code")
    if not unique_code:
        raise ValueError("Error: 'unique_code' is required in the input data.")
    print("inprocess data:",unique_code)
    if os.path.exists(filename):
        with open(filename, 'r') as file:
            data = json.load(file)
    else:
        data = []

    entry_found = False
    for entry in data:
        if entry['unique_code'] == unique_code:
            entry.update({k: v for k, v in data_json.items() if k in entry})
            entry_found = True
            break
    if not entry_found:
        new_entry = {
            "unique_code": unique_code,
            "JWT": data_json.get("JWT"),
            "module": data_json.get("module", None)
        }
        data.append(new_entry)
    with open(filename, 'w') as file:
        json.dump(data, file, indent=4)
    
    return data

"""
# Example usage
updated_data = update_json_entry("code123d", "some", True)
print(updated_data)
"""
