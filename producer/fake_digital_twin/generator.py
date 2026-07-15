import random
import time
import uuid

from models import TurbineEvent


class WindTurbineSimulator:
    """
    Simulador con estado de un aerogenerador.

    Los valores evolucionan gradualmente para evitar cambios completamente
    aleatorios entre un evento y el siguiente.
    """

    RATED_POWER_KW = 3000.0
    CUT_IN_WIND_MS = 3.0
    RATED_WIND_MS = 12.0
    CUT_OUT_WIND_MS = 25.0

    def __init__(
        self,
        turbine_id: str = "WT-001",
        location_id: str = "barakaldo-wind-farm",
        initial_wind_speed_ms: float = 8.0,
    ) -> None:
        self.turbine_id = turbine_id
        self.location_id = location_id

        self.wind_speed_ms = initial_wind_speed_ms
        self.nacelle_temperature_c = 38.0
        self.vibration_mm_s = 1.8

    @staticmethod
    def _limit(value: float, minimum: float, maximum: float) -> float:
        """Mantiene un valor dentro de unos límites."""
        return max(minimum, min(value, maximum))

    def _update_wind_speed(self) -> float:
        """
        Hace evolucionar suavemente el viento.

        Más adelante, este valor podrá tomar como referencia los datos
        obtenidos desde Open-Meteo.
        """
        variation = random.uniform(-0.7, 0.7)
        self.wind_speed_ms = self._limit(
            self.wind_speed_ms + variation,
            0.0,
            30.0,
        )
        return self.wind_speed_ms

    def _calculate_rotor_rpm(self, wind_speed_ms: float) -> float:
        """Calcula las RPM aproximadas a partir del viento."""
        if wind_speed_ms < self.CUT_IN_WIND_MS:
            return 0.0

        if wind_speed_ms >= self.CUT_OUT_WIND_MS:
            return 0.0

        rpm = 2.0 + (wind_speed_ms * 1.35)
        rpm += random.uniform(-0.4, 0.4)

        return self._limit(rpm, 0.0, 20.0)

    def _calculate_power_kw(self, wind_speed_ms: float) -> float:
        """
        Calcula una curva de potencia simplificada.

        Entre la velocidad de arranque y la velocidad nominal, la potencia
        aumenta aproximadamente de forma cúbica.
        """
        if wind_speed_ms < self.CUT_IN_WIND_MS:
            return 0.0

        if wind_speed_ms >= self.CUT_OUT_WIND_MS:
            return 0.0

        if wind_speed_ms >= self.RATED_WIND_MS:
            power_kw = self.RATED_POWER_KW
        else:
            normalized_wind = (
                (wind_speed_ms - self.CUT_IN_WIND_MS)
                / (self.RATED_WIND_MS - self.CUT_IN_WIND_MS)
            )
            power_kw = self.RATED_POWER_KW * normalized_wind**3

        power_kw += random.uniform(-25.0, 25.0)

        return self._limit(power_kw, 0.0, self.RATED_POWER_KW)

    def _calculate_blade_pitch(self, wind_speed_ms: float) -> float:
        """Simula el ángulo de las palas."""
        if wind_speed_ms < self.CUT_IN_WIND_MS:
            return 90.0

        if wind_speed_ms <= self.RATED_WIND_MS:
            return self._limit(
                2.0 + random.uniform(-0.5, 0.5),
                0.0,
                5.0,
            )

        pitch = 2.0 + ((wind_speed_ms - self.RATED_WIND_MS) * 2.2)
        return self._limit(pitch, 2.0, 45.0)

    def _update_temperature(self, power_kw: float) -> float:
        """Hace variar la temperatura según la carga del aerogenerador."""
        target_temperature = 32.0 + (power_kw / self.RATED_POWER_KW) * 30.0

        self.nacelle_temperature_c += (
            target_temperature - self.nacelle_temperature_c
        ) * 0.12

        self.nacelle_temperature_c += random.uniform(-0.4, 0.4)
        self.nacelle_temperature_c = self._limit(
            self.nacelle_temperature_c,
            20.0,
            90.0,
        )

        return self.nacelle_temperature_c

    def _update_vibration(
        self,
        rotor_rpm: float,
        nacelle_temperature_c: float,
    ) -> float:
        """Relaciona vibración con RPM, temperatura y pequeñas anomalías."""
        target_vibration = 0.8 + rotor_rpm * 0.12

        if nacelle_temperature_c > 65.0:
            target_vibration += (nacelle_temperature_c - 65.0) * 0.15

        # Anomalía ocasional para generar eventos WARNING.
        if random.random() < 0.03:
            target_vibration += random.uniform(3.5, 6.5)

        self.vibration_mm_s += (
            target_vibration - self.vibration_mm_s
        ) * 0.25

        self.vibration_mm_s += random.uniform(-0.15, 0.15)
        self.vibration_mm_s = self._limit(
            self.vibration_mm_s,
            0.0,
            12.0,
        )

        return self.vibration_mm_s

    def _determine_status(
        self,
        wind_speed_ms: float,
        nacelle_temperature_c: float,
        vibration_mm_s: float,
    ) -> str:
        """Determina el estado operativo del aerogenerador."""
        if (
            wind_speed_ms >= self.CUT_OUT_WIND_MS
            or nacelle_temperature_c >= 85.0
            or vibration_mm_s >= 9.0
        ):
            return "STOPPED"

        if nacelle_temperature_c >= 75.0 or vibration_mm_s >= 7.0:
            return "WARNING"

        if wind_speed_ms < self.CUT_IN_WIND_MS:
            return "STOPPED"

        return "RUNNING"

    def generate_event(self) -> TurbineEvent:
        """Genera el siguiente evento del gemelo digital."""
        wind_speed_ms = self._update_wind_speed()
        rotor_rpm = self._calculate_rotor_rpm(wind_speed_ms)
        power_kw = self._calculate_power_kw(wind_speed_ms)
        blade_pitch_deg = self._calculate_blade_pitch(wind_speed_ms)

        nacelle_temperature_c = self._update_temperature(power_kw)
        vibration_mm_s = self._update_vibration(
            rotor_rpm,
            nacelle_temperature_c,
        )

        operating_status = self._determine_status(
            wind_speed_ms,
            nacelle_temperature_c,
            vibration_mm_s,
        )

        if operating_status == "STOPPED":
            rotor_rpm = 0.0
            power_kw = 0.0

        return TurbineEvent(
            event_id=str(uuid.uuid4()),
            turbine_id=self.turbine_id,
            location_id=self.location_id,
            event_time=int(time.time() * 1000),
            wind_speed_ms=round(wind_speed_ms, 2),
            rotor_rpm=round(rotor_rpm, 2),
            power_kw=round(power_kw, 2),
            nacelle_temperature_c=round(
                nacelle_temperature_c,
                2,
            ),
            vibration_mm_s=round(vibration_mm_s, 2),
            blade_pitch_deg=round(blade_pitch_deg, 2),
            operating_status=operating_status,
        )
