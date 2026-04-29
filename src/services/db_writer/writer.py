import json
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker
from kafka import KafkaConsumer
from src.db.orm_models import Base, Telemetry, Prediction

# Configurações de conexão
DB_URL = "postgresql://engine_user:engine_password@localhost:5432/marine_telemetry"
engine = create_engine(DB_URL)
Session = sessionmaker(bind=engine)

def init_db():
    # 1. Cria as tabelas normais do Postgres
    Base.metadata.create_all(engine)
    
    # 2. Converte para Hypertables (O poder do TimescaleDB)
    with engine.connect() as conn:
        conn.execute(text("COMMIT")) # Timescale precisa de transação limpa
        try:
            conn.execute(text("SELECT create_hypertable('telemetry', 'timestamp', if_not_exists => TRUE);"))
            conn.execute(text("SELECT create_hypertable('predictions', 'timestamp', if_not_exists => TRUE);"))
            print("Hypertables created successfully!")
        except Exception as e:
            print(f"Note: {e}") # Geralmente significa que já são hypertables

def start_ingestion():
    consumer = KafkaConsumer(
        'raw_telemetry', 'engine_diagnostics',
        bootstrap_servers=['localhost:9092'],
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )
    
    session = Session()
    print("Ingestion started. Saving data to TimescaleDB...")

    try:
        for message in consumer:
            data = message.value
            
            if message.topic == 'raw_telemetry':
                allowed_keys = Telemetry.__table__.columns.keys()
                safe_data = {k: v for k, v in data.items() if k in allowed_keys}
                entry = Telemetry(**safe_data)
            else:
                allowed_keys = Prediction.__table__.columns.keys()
                safe_data = {k: v for k, v in data.items() if k in allowed_keys}
                entry = Prediction(**safe_data)
                
            session.add(entry)
            session.commit()
            print(f"Saved: {message.topic} | {data['timestamp']}", end='\r')

    except Exception as e:
        session.rollback()
        print(f"\nError: {e}")
    finally:
        session.close()

if __name__ == "__main__":
    init_db()
    start_ingestion()