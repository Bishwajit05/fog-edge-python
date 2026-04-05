"""
co2_sensor.py
-------------
Simulates a CO2 / air-quality sensor (300–2000 ppm).
Gradually drifts upward when "occupancy" is high, recovers with ventilation events.
"""

import random
import time
from sensors.base_sensor import BaseSensor


class CO2Sensor(BaseSensor):
    """
    Virtual CO2 sensor.
    Models occupancy-driven CO2 build-up with random ventilation resets.
    """

    def __init__(self, config: dict, fog_url: str):
        super().__init__("co2", config, fog_url)
        self._current_level = 450.0     # baseline outdoor CO2 level (ppm)
        self._occupancy = True          # simulated room occupancy

    def read(self) -> float:
        """
        CO2 rises while occupied, drops sharply on random ventilation events.
        """
        # 5% chance of a ventilation event (window opened / air purifier on)
        if random.random() < 0.05:
            self._current_level = random.uniform(400.0, 500.0)
            self.logger.debug("Ventilation event — CO2 reset to %.1f ppm", self._current_level)

        # Slow drift: occupied = +5–20 ppm, unoccupied = -2–5 ppm
        if self._occupancy:
            delta = random.uniform(5.0, 20.0)
        else:
            delta = -random.uniform(2.0, 5.0)

        self._current_level += delta + random.gauss(0, 3.0)
        return max(self.min_value, min(self.max_value, self._current_level))
