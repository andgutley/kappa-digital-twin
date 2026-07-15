from dataclasses import asdict, dataclass
from typing import Dict


@dataclass(frozen=True)
class TurbineEvent:
    """
    Representa un evento generado por el gemelo digital del aerogenerador.

    Los nombres y tipos de los campos deben coincidir con el esquema Avro
    definido en schemas/turbine_event.avsc.
    """

    event_id: str
    turbine_id: str
    location_id: str
    event_time: int
    wind_speed_ms: float
    rotor_rpm: float
    power_kw: float
    nacelle_temperature_c: float
    vibration_mm_s: float
    blade_pitch_deg: float
    operating_status: str
    source: str = "digital-twin"

    def to_dict(self) -> Dict[str, object]:
        """Convierte el evento en un diccionario serializable."""
        return asdict(self)
