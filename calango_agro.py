import requests, csv
from prefect import flow, task
from prefect.blocks.system import Secret
from dominios import MunicipioConsolidado, Previsao
import json
from pathlib import Path
from dataclasses import asdict

PAST_DAYS = 30
FORECAST_DAYS = 7
TIMEZONE = "America/Sao_Paulo"


PASTA = Path(__file__).parent / "dados"
PASTA.mkdir(exist_ok=True)
ARQUIVO = PASTA / "previsoes_e_temperatura.json"

@task(retries=3, retry_delay_seconds=5)
def buscar_previsoes_municipio_open_meteo( municipio: dict ) -> dict :
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": municipio["latitude"],
        "longitude": municipio["longitude"],
        "past_days": PAST_DAYS,
        "forecast_days": FORECAST_DAYS,
        "daily": "precipitation_sum",
        "timezone": TIMEZONE,
        "current": "temperature_2m",
    }

    resp_previsoes = requests.get(url, params=params, timeout=30)
    resp_previsoes.raise_for_status()

    return {
        "municipio_id": municipio["id"],
        "municipio_nome": municipio["nome"],
        "payload": resp_previsoes.json(),
    }


@task(retries=3, retry_delay_seconds=5)
def buscar_temperatura_atual_municipio_openweather( municipio: dict) -> dict: 
    api_key = Secret.load("api-key-clima").get()
    url = "https://api.openweathermap.org/data/2.5/weather"
    params = {
        "lat": municipio["latitude"],
        "lon": municipio["longitude"],
        "units": "metric", 
        "appid": api_key
    }
    resp = requests.get(url, params=params,timeout=30)

    if not resp.ok:
        raise RuntimeError(
            f"OpenWeatherMap.response {resp.status_code}: "
            f"{resp.json().get('message', resp.reason)}"
        )

    return  {
        "municipio_id": municipio["id"], 
        "municipio_nome": municipio["nome"], 
        "payload": resp.json(),
    }


@flow(log_prints=True)
def pipeline_seguro_parametrico():
    print("****************Iniciando*****************")

    with open("dados/carteira.csv", mode="r", encoding="utf-8", newline="") as arquivo:
        dados_municipios_csv = list(csv.DictReader(arquivo, delimiter=","))

    lista_municipios: list[dict] = []
    municipios_vistos: set[tuple[str, str]] = set()
    proximo_id = 1

    for linha in dados_municipios_csv:
        nome = linha["municipio"].strip()
        uf = linha["uf"].strip()
        chave = (nome, uf)

        if chave not in municipios_vistos:
            municipios_vistos.add(chave)

            municipio = {
                "id": proximo_id,
                "nome": nome,
                "uf": uf,
                "latitude": float(linha["latitude"]),
                "longitude": float(linha["longitude"]),
            }
            lista_municipios.append(municipio)
            proximo_id = proximo_id + 1

    previsoes_open_meteo_future = buscar_previsoes_municipio_open_meteo.map(lista_municipios)
    temperaturas_open_weather_future = buscar_temperatura_atual_municipio_openweather.map(lista_municipios)

    mapa_municipios: dict[str, MunicipioConsolidado] = {}

    for future in temperaturas_open_weather_future: 
        dados = future.result()
        municipio_consolidado = MunicipioConsolidado(
            id = dados["municipio_id"],
            nome = dados["municipio_nome"],
            temperatura_open_weather=dados['payload']['main']['temp'],
        )

        mapa_municipios[municipio_consolidado.nome] = municipio_consolidado
       

    for future in previsoes_open_meteo_future:
        dados = future.result()
        municipio = mapa_municipios[dados['municipio_nome']]
        municipio.temperatura_open_meteo = dados['payload']['current']['temperature_2m']

        datas = dados["payload"]["daily"]["time"]
        chuvas = dados["payload"]["daily"]["precipitation_sum"]

        for i in range(len(datas)):
            previsao_dia = Previsao(
                data=datas[i],
                quantidade_chuva=float(chuvas[i]),
            )
            municipio.previsoes.append(previsao_dia)
        diferenca = abs(municipio.temperatura_open_meteo - municipio.temperatura_open_weather)
        #Se a temperatura nas duas APIs consultadas forem maior que 3, então, marca o município como suspeito.
        municipio.suspeito = diferenca > 3.0
    
    mapa_serializavel = {
        str(municipio_nome): asdict(municipio)
        for municipio_nome, municipio in mapa_municipios.items()
    }

    ARQUIVO.write_text(
        json.dumps(mapa_serializavel, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    print("***************Finalizando****************")

if __name__ == "__main__":
    pipeline_seguro_parametrico()