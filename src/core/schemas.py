# src/core/schemas.py
from pydantic import BaseModel, Field
from datetime import datetime

class EngineTelemetry(BaseModel):
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    

    Vibration_X: float
    Vibration_Y: float
    Vibration_Z: float
    Fuel_Flow: float
    Air_Pressure: float
    Oil_Temp: float
    Oil_Pressure: float
    Cylinder1_Pressure: float
    Cylinder1_Exhaust_Temp: float
    Cylinder2_Pressure: float
    Cylinder2_Exhaust_Temp: float
    Cylinder3_Pressure: float
    Cylinder3_Exhaust_Temp: float
    Cylinder4_Pressure: float
    Cylinder4_Exhaust_Temp: float