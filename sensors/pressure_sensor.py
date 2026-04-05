"""
pressure_sensor.py
------------------
Simulates a barometric pressure sensor (950–1050 hPa).
Slow random walk models realistic weather-driven pressure changes.
"""

import random
from sensors.base_sensor import BaseSensor


class PressureSensor(BaseSensor):
    """
    Virtual barometric pressure sensor.
    Slow random walk with gaussian noise models weather patterns.
    """

    def __init__(self, config: dict, fog_url: str):
        super().__init__("pressure", config, fog_url)
        self._current = 1013.25   # standard sea-level pressure (hPa)

    def read(self) -> float:
        """
        Small random walk step plus noise simulates realistic pressure variation.
        """
        step = random.gauss(0, 0.5)   # slow drift
        self._current += step
        # Soft clamp: if out of range, nudge back toward centre
        if self._current > self.max_value:
            self._current -= random.uniform(0.5, 2.0)
        elif self._current < self.min_value:
            self._current += random.uniform(0.5, 2.0)
        return round(self._current, 2)
