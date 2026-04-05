"""
humidity_sensor.py
------------------
Simulates a relative humidity sensor (0–100 %RH).
Humidity is inversely correlated with temperature — rises at night, drops midday.
"""

import math
import random
import time
from sensors.base_sensor import BaseSensor


class HumiditySensor(BaseSensor):
    """Virtual relative-humidity sensor."""

    def __init__(self, config: dict, fog_url: str):
        super().__init__("humidity", config, fog_url)
        self._start_time = time.time()

    def read(self) -> float:
        """
        Humidity inversely follows the temperature cycle, with random noise.
        """
        elapsed = time.time() - self._start_time
        # Phase-shifted by pi so humidity peaks when temperature troughs
        cycle = math.sin(2 * math.pi * elapsed / 120 + math.pi)
        mid = (self.max_value + self.min_value) / 2
        amplitude = (self.max_value - self.min_value) / 2
        value = mid + amplitude * 0.5 * cycle + random.gauss(0, 3.0)
        return max(self.min_value, min(self.max_value, value))
