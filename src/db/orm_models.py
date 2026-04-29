from sqlalchemy import Column, Float, String, DateTime, Boolean, BigInteger
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.sql import func

Base = declarative_base()

class Telemetry(Base):
    """Raw telemetry table (1Hz)"""
    __tablename__ = 'telemetry'
    
    # In TimescaleDB, the timestamp is our main time key
    timestamp = Column(DateTime(timezone=True), primary_key=True, server_default=func.now())
    Shaft_RPM = Column(Float)
    Engine_Load = Column(Float)
    Fuel_Flow = Column(Float)
    Oil_Pressure = Column(Float)
    Oil_Temp = Column(Float)
    Air_Pressure = Column(Float)
    Vibration_Z = Column(Float)
    Fuel_Flow = Column(Float)
    Cylinder1_Exhaust_Temp = Column(Float)
    Cylinder2_Exhaust_Temp = Column(Float)
    Cylinder3_Exhaust_Temp = Column(Float)
    Cylinder4_Exhaust_Temp = Column(Float)
    Vibration_X = Column(Float)
    Vibration_Y = Column(Float)
    Cylinder1_Pressure = Column(Float)
    Cylinder2_Pressure = Column(Float)
    Cylinder3_Pressure = Column(Float)
    Cylinder4_Pressure = Column(Float)

class Prediction(Base):
    """AI results table"""
    __tablename__ = 'predictions'
    
    timestamp = Column(DateTime(timezone=True), primary_key=True)
    diagnosis = Column(String)
    confidence = Column(Float)
    health_score = Column(Float)
    is_alert = Column(Boolean)