from datetime import datetime
from pydantic import BaseModel

class SensorEvent(BaseModel):
    ts: datetime
    sensor_id: str
    sensor_type: str
    value: float
    unit: str
    location: str
