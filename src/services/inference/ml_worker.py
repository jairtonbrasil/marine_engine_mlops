"""
=============================================================================
ML INFERENCE WORKER (PRODUCTION BROADCASTER)
=============================================================================
1. Consumes 'raw_telemetry' (Kafka)
2. Manages 15s Window (Redis)
3. Predicts Diagnosis (LightGBM)
4. Broadcasts Results to 'engine_diagnostics' (Kafka)
"""

import json
import time
import redis
import joblib
import pandas as pd
import numpy as np
import sys
import os
from kafka import KafkaConsumer, KafkaProducer

class InferenceWorker:
    def __init__(self, model_path: str, kafka_broker: str = 'localhost:9092', redis_host: str = 'localhost'):
        print("Initializing ML Inference Worker...")
        
        # 1. Load the Production Pipeline (Model + Scaler + Map)
        try:
            # Usando v1.pkl como base, ajuste se o seu arquivo for v2.pkl
            self.pipeline = joblib.load(model_path)
            self.diagnosis_map = self.pipeline.diagnosis_map
            print(f"Model loaded successfully from {model_path}")
        except Exception as e:
            print(f"CRITICAL: Failed to load model at {model_path}. Error: {e}")
            sys.exit(1)

        # 2. Connect to Redis (State Buffer)
        self.redis_client = redis.Redis(host=redis_host, port=6379, decode_responses=True)
        self.buffer_key = "engine_30s_buffer"
        print("Connected to Redis State Cache.")

        # 3. KAFKA CONSUMER: Listening to the Ship
        self.consumer = KafkaConsumer(
            'raw_telemetry',
            bootstrap_servers=[kafka_broker],
            auto_offset_reset='latest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )

        # 4. KAFKA PRODUCER: Broadcasting to the Dashboard
        self.producer = KafkaProducer(
            bootstrap_servers=[kafka_broker],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("Kafka Pipeline established (Consumer + Producer).")
        

        self.EXPECTED_FEATURES = [
            "Oil_Pressure", "Oil_Temp", "Air_Pressure", "Vibration_Z", "Fuel_Flow",
            "Cylinder2_Exhaust_Temp", "Cylinder3_Exhaust_Temp", "Vibration_Y",
            "Cylinder1_Exhaust_Temp", "Vibration_X", "Cylinder4_Exhaust_Temp",
            "Cylinder2_Pressure", "Cylinder4_Pressure", "Cylinder3_Pressure",
            "Cylinder1_Pressure"
        ]

    def update_buffer(self, raw_data: dict):
        """Pushes data to Redis and maintains the 30-sample limit."""
        self.redis_client.lpush(self.buffer_key, json.dumps(raw_data))
        self.redis_client.ltrim(self.buffer_key, 0, 14)

    def get_engineered_features(self) -> pd.DataFrame:
            """Pega APENAS a última leitura do Redis (Sem borrão de média)."""

            record = self.redis_client.lindex(self.buffer_key, 0)
            
            if not record:
                return None
                
            data = json.loads(record)
            

            features = {col: data[col] for col in self.EXPECTED_FEATURES if col in data}
                
            return pd.DataFrame([features])[self.EXPECTED_FEATURES]

    def run(self):
        print("\nWorker Active. Monitoring stream and broadcasting diagnostics...\n")

        self.redis_client.delete(self.buffer_key)
        
        for message in self.consumer:
            telemetry = message.value
            self.update_buffer(telemetry)
            
            X_inference = self.get_engineered_features()
            
            if X_inference is None:

                count = self.redis_client.llen(self.buffer_key)
                print(f"Buffering: {count}/30s...", end='\r')
                continue
                
            # ML Prediction
            # O pipeline (StandardScaler + LGBM) trata a escala automaticamente
            probs = self.pipeline.predict_proba(X_inference)[0]
            predicted_class = np.argmax(probs)
            confidence = probs[predicted_class] * 100
            health_score = probs[0] * 100
            diagnosis = self.diagnosis_map.get(predicted_class, "Unknown State")
            
            # --- BROADCAST LOGIC (PARA O FASTAPI/REACT) ---
            diagnostic_payload = {
                "timestamp": telemetry['timestamp'],
                "diagnosis": diagnosis,
                "confidence": round(confidence, 2),
                "health_score": round(health_score, 2),
                "is_alert": bool(predicted_class != 0)
            }
            
            # Envia o diagnóstico para o tópico de saída do Kafka
            self.producer.send('engine_diagnostics', value=diagnostic_payload)
            
            # Feedback visual no terminal do Worker
            status_icon = "🟢" if not diagnostic_payload['is_alert'] else "🔴"
            print(f"{status_icon} [{telemetry['timestamp']}] {diagnosis} ({confidence:.1f}%) | Health: {health_score:.1f}%")

if __name__ == "__main__":
  
    MODEL_PATH = os.path.join(os.path.dirname(__file__), "../../../models/marine_engine_v2.pkl")
    
    worker = InferenceWorker(model_path=MODEL_PATH)
    worker.run()