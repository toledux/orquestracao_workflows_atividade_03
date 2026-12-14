import csv
import json
from pathlib import Path
from prefect import flow

CAMINHO_CSV = Path(__file__).parent / "dados" / "carteira.csv"
CAMINHO_JSON = Path(__file__).parent / "dados" / "previsoes_e_temperatura.json"
FORECAST_DAYS = 7


@flow(log_prints=True)
def pipeline_indenizacao(
    caminho_csv: str = str(CAMINHO_CSV),
    caminho_json: str = str(CAMINHO_JSON),
) -> dict[str, list[dict]]:
    print("======= Iniciando Pipeline de Indenização =======")

    arquivo_csv = Path(caminho_csv)
    arquivo_json = Path(caminho_json)

    with open(arquivo_csv, mode="r", encoding="utf-8", newline="") as f_csv:
        apolices_csv = list(csv.DictReader(f_csv, delimiter=","))

    if not arquivo_json.exists():
        raise FileNotFoundError(
            f"Arquivo consolidado não encontrado em '{arquivo_json}'. "
            "Garanta que a coleta (calango_agro.py) tenha concluído com sucesso."
        )

    dados_municipios = json.loads(arquivo_json.read_text(encoding="utf-8"))

    # Normaliza as chaves do JSON apenas pelo nome do município
    mapa_por_nome: dict[str, dict] = {}
    for chave_json, mun in dados_municipios.items():
        if isinstance(mun, dict):
            nome_chave = str(mun.get("nome") or chave_json).strip()
            mapa_por_nome[nome_chave] = mun

    indenizacoes: list[dict] = []
    alertas: list[dict] = []
    conferencia_manual: list[dict] = []

    for linha in apolices_csv:
        id_apolice = linha["apolice"].strip()
        nome_municipio = linha["municipio"].strip()
        uf = linha["uf"].strip()
        limite = float(linha["limite_chuva_mm"])
        valor_segurado = float(linha["valor_segurado"])
        fator = float(linha["fator"])

        municipio = mapa_por_nome.get(nome_municipio)

        # Regra 8: município ausente, suspeito ou com falha vai para conferência manual
        if municipio is None:
            conferencia_manual.append(
                {
                    "apolice": id_apolice,
                    "municipio": nome_municipio,
                    "uf": uf,
                    "motivo": "Município não encontrado no JSON consolidado",
                }
            )
            continue

        suspeito = bool(municipio.get("suspeito", False))
        previsoes = municipio.get("previsoes", [])

        acumulado = 0.0
        valores_chuva: list[float] = []
        falha_dados = len(previsoes) == 0

        for item in previsoes:
            chuva = item.get("quantidade_chuva")
            if chuva is None:
                falha_dados = True
                break
            valor = float(chuva)
            acumulado = acumulado + valor
            valores_chuva.append(valor)

        dias_previstos = (
            valores_chuva[-FORECAST_DAYS:]
            if len(valores_chuva) >= FORECAST_DAYS
            else valores_chuva
        )
        previsao_7_dias = sum(dias_previstos)

        if suspeito or falha_dados:
            conferencia_manual.append(
                {
                    "apolice": id_apolice,
                    "municipio": nome_municipio,
                    "uf": uf,
                    "acumulado_chuva": acumulado,
                    "previsao_7_dias": previsao_7_dias,
                    "motivo": "Município suspeito ou com falha nos dados",
                }
            )
            continue

        # Regra 6: chuva acumulada abaixo do limite contratado gera indenização
        if acumulado < limite:
            valor_indenizacao = valor_segurado * fator
            indenizacoes.append(
                {
                    "apolice": id_apolice,
                    "municipio": nome_municipio,
                    "uf": uf,
                    "acumulado_chuva": acumulado,
                    "limite": limite,
                    "valor_indenizacao": valor_indenizacao,
                }
            )

        # Regra 7: limite <= acumulado <= 1.2 * limite e previsão 7 dias < 5 mm
        elif limite <= acumulado <= (1.2 * limite) and previsao_7_dias < 5.0:
            alertas.append(
                {
                    "apolice": id_apolice,
                    "municipio": nome_municipio,
                    "uf": uf,
                    "acumulado_chuva": acumulado,
                    "limite": limite,
                    "previsao_7_dias": previsao_7_dias,
                }
            )

    for item in indenizacoes:
        print(
            f"[INDENIZAÇÃO] {item['apolice']} - {item['municipio']}/{item['uf']}: "
            f"R$ {item['valor_indenizacao']:.2f} | acumulado={item['acumulado_chuva']:.2f} mm "
            f"(limite={item['limite']:.2f} mm)"
        )

    for item in alertas:
        print(
            f"[ALERTA] {item['apolice']} - {item['municipio']}/{item['uf']}: "
            f"acumulado={item['acumulado_chuva']:.2f} mm (limite={item['limite']:.2f} mm) | "
            f"previsão 7d={item['previsao_7_dias']:.2f} mm"
        )

    for item in conferencia_manual:
        print(
            f"[CONFERÊNCIA MANUAL] {item['apolice']} - {item['municipio']}/{item['uf']}: "
            f"{item['motivo']}"
        )

    print(
        f"Resumo -> Indenizações: {len(indenizacoes)} | "
        f"Alertas: {len(alertas)} | Conferência manual: {len(conferencia_manual)}"
    )
    print("======= Finalizando Pipeline de Indenização =======")

    return {
        "indenizacoes": indenizacoes,
        "alertas": alertas,
        "conferencia_manual": conferencia_manual,
    }


if __name__ == "__main__":
    pipeline_indenizacao()