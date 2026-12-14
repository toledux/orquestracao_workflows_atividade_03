from dataclasses import dataclass, field

@dataclass
class Previsao:
    data: str
    quantidade_chuva: float

@dataclass
class MunicipioConsolidado:
    id: int
    nome: str
    temperatura_open_meteo: float | None = None
    temperatura_open_weather: float | None = None
    previsoes: list[Previsao] = field(default_factory=list)
    suspeito: bool = False

@dataclass
class ResultadoIndenizacao:
    id_apolice: str
    municipio_id: int
    nome_municipio: str
    acumulado_chuva: float
    previsao_7_dias: float
    valor_indenizacao: float = 0.0
    motivo: str = ""