SENSOR_PROFILES = {
    "temperature": {"unit": "C", "mean": 22.0, "std": 1.5, "min": -10.0, "max": 45.0, "anomaly_min": -30.0, "anomaly_max": 95.0},
    "humidity": {"unit": "%", "mean": 45.0, "std": 7.0, "min": 10.0, "max": 90.0, "anomaly_min": -5.0, "anomaly_max": 120.0},
    "pressure": {"unit": "kPa", "mean": 101.3, "std": 2.0, "min": 90.0, "max": 115.0, "anomaly_min": 60.0, "anomaly_max": 160.0},
    "vibration": {"unit": "g", "mean": 0.2, "std": 0.15, "min": 0.0, "max": 2.0, "anomaly_min": 0.0, "anomaly_max": 12.0},
}

LOCATIONS = [
    "Склад",
    "Котельная",
    "Цех_1",
    "Цех_2",
    "Лаборатория",
]
