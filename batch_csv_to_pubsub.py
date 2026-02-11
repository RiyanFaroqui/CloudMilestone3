import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
import json
import logging
import csv

# Define transformation logic based on your schema
def process_row(element):
    """Parses CSV row, filters, converts units, returns JSON."""
    try:
        # csv.reader returns a list of strings
        # time, profileName, temperature, humidity, pressure
        time_val = element[0]
        profile_name = element[1]
        
        # Handle potential empty strings/nulls for numerical fields
        temp_c = float(element[2]) if element[2] and element[2] != 'null' else None
        humidity = float(element[3]) if element[3] and element[3] != 'null' else None
        pressure_kpa = float(element[4]) if element[4] and element[4] != 'null' else None

        # 1. Filter: Eliminate records with missing crucial measurements
        if temp_c is None or pressure_kpa is None:
            logging.info(f"Dropping record: {element}")
            return None

        # 2. Convert: kPa to psi and Celsius to Fahrenheit
        pressure_psi = pressure_kpa / 6.895
        temperature_f = (temp_c * 1.8) + 32
        
        # Create output dictionary
        output = {
            "time": time_val,
            "profileName": profile_name,
            "pressure_psi": round(pressure_psi, 2),
            "temperature_f": round(temperature_f, 2),
            "humidity": humidity # Keeping humidity as is
        }
        return json.dumps(output).encode('utf-8')
    except Exception as e:
        logging.error(f"Error processing row {element}: {e}")
        return None

def run():
    # --- CONFIGURATION ---
    # Replace with your actual project details or use environment variables
    PROJECT_ID = "clean-result-487023-v6" 
    BUCKET_NAME = f"{PROJECT_ID}-bucket"
    INPUT_FILE = f"gs://{BUCKET_NAME}/Labels.csv" # Ensure CSV is here
    OUTPUT_TOPIC = f"projects/{PROJECT_ID}/topics/smart_meter_processed"
    # ---------------------

    options = PipelineOptions([
        "--runner=DataflowRunner",
        f"--project={PROJECT_ID}",
        "--region=northamerica-northeast2",
        f"--temp_location=gs://{BUCKET_NAME}/tmp",
        "--experiment=use_unsupported_python_version"
    ])

    with beam.Pipeline(options=options) as p:
        # 1. Read from CSV in Cloud Storage
        (p 
         | "ReadFromCSV" >> beam.io.ReadFromText(INPUT_FILE, skip_header_lines=1)
         | "ParseCSV" >> beam.Map(lambda line: next(csv.reader([line])))
         | "ProcessMeasurement" >> beam.Map(process_row)
         | "FilterNone" >> beam.Filter(lambda x: x is not None)
         # 2. Write to PubSub
         | "WriteToPubSub" >> beam.io.WriteToPubSub(topic=OUTPUT_TOPIC)
        )

if __name__ == '__main__':
    logging.getLogger().setLevel(logging.INFO)
    run()