"""
temperature_sensor.py
---------------------
Simulates an indoor/outdoor temperature sensor.
Uses a sine-wave trend with gaussian noise to mimic realistic diurnal variation.
"""

import math
import random
import time
from sensors.base_sensor import BaseSensor


class TemperatureSensor(BaseSensor):
    """
    Virtual temperature sensor.

    Simulates temperature using a sinusoidal daily cycle (cold at night,
    warm during the day) plus random gaussian noise.
    """

    def __init__(self, config: dict, fog_url: str):
        super().__init__("temperature", config, fog_url)
        self._start_time = time.time()

    def read(self) -> float:
        """
        Generate a temperature reading using a 24-hour sinusoidal model.
        Period is compressed to ~120 seconds for demo purposes.
        """
        elapsed = time.time() - self._start_time
        # Compressed period: 120 s represents 24 h
        cycle = math.sin(2 * math.pi * elapsed / 120)
        mid = (self.max_value + self.min_value) / 2
        amplitude = (self.max_value - self.min_value) / 2
        value = mid + amplitude * 0.6 * cycle + random.gauss(0, 1.5)
        # Clamp to valid range
        return max(self.min_value, min(self.max_value, value))
