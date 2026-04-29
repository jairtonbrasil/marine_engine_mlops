import time
import json
import pandas as pd
import sys
import os

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../../..')))
from src.core.schemas import EngineTelemetry
from kafka import KafkaProducer

class RawSensorReplayer:
    def __init__(self, csv_path: str, broker_url: str = 'localhost:9092'):
        self.producer = KafkaProducer(
            bootstrap_servers=[broker_url],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print(f"Loading raw dataset from {csv_path}...")
        try:
            self.df = pd.read_csv(csv_path)
            print(f"Total rows to replay: {len(self.df)}")
        except FileNotFoundError:
            print(f"CRITICAL: Dataset not found at {csv_path}")
            sys.exit(1)
            
        self.sensors = [
            'Oil_Pressure', 'Oil_Temp', 'Air_Pressure', 'Vibration_Z', 'Fuel_Flow',
            'Cylinder2_Exhaust_Temp', 'Cylinder3_Exhaust_Temp', 'Vibration_Y',
            'Cylinder1_Exhaust_Temp', 'Vibration_X', 'Cylinder4_Exhaust_Temp',
            'Cylinder2_Pressure', 'Cylinder4_Pressure', 'Cylinder3_Pressure',
            'Cylinder1_Pressure'
        ]

    def run(self, topic_name: str = 'raw_telemetry'):
        print("\n--- RAW DATASET REPLAYER ACTIVE ---")
        print(f"Publishing to '{topic_name}' at 1Hz...")
        
        try:
            for index, row in self.df.iterrows():
                # Extract physical data
                raw_data = {sensor: row[sensor] for sensor in self.sensors}
                
                # Validate
                validated_data = EngineTelemetry(**raw_data)
                payload = validated_data.model_dump(mode='json')
                
                # Publish
                self.producer.send(topic_name, value=payload)
                
                # Get the actual label just for terminal monitoring (it is NOT sent to Kafka)
                actual_label = int(row.get('Fault_Label', -1))
                print(f"[{payload['timestamp']}] Emitted Row {index} | True CSV State: {actual_label}")
                
                time.sleep(1)
                
        except KeyboardInterrupt:
            print("\nReplayer manually stopped.")
        finally:
            self.producer.flush()
            print("Kafka connection closed.")

if __name__ == "__main__":
    # Adjust this path
    DATASET_PATH = os.path.join(os.path.dirname(__file__), "marine_engine_fault_dataset.csv") 
    replayer = RawSensorReplayer(csv_path=DATASET_PATH)
    replayer.run()