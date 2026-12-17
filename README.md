# Calango Agro — Pipeline de Seguro Paramétrico (Prefect)

Este projeto implementa uma pipeline de dados orquestrada com **Prefect** e **Docker Compose** para coleta de dados climáticos (Open-Meteo e OpenWeather) e apuração de indenizações, alertas e conferência manual a partir de uma carteira de apólices.

---

## Arquitetura

O projeto é composto pelos seguintes artefatos:

| Artefato | Descrição |
|---|---|
| `Dockerfile.worker` | Define a imagem utilizada pelo worker. Essa imagem também é usada na inicialização para criar o *work pool* e executar o deploy assim que o servidor do Prefect estiver disponível. |
| `calango_agro.py` | Flow responsável pelas tarefas de consulta às APIs climáticas e geração do arquivo `dados/previsoes_e_temperatura.json`. |
| `indenizacao.py` | Flow que consome o arquivo `dados/previsoes_e_temperatura.json` gerado pelo `calango_agro.py` e gera as classificações de **Alertas**, **Indenização** e **Conferência Manual**. |
| `dominios.py` | Contém as definições dos domínios utilizados em `calango_agro.py` e `indenizacao.py`. |
| `deploy.py` | Componente responsável por registrar/executar os *deployments* dos flows no Prefect. |
| `dados/carteira.csv` | Arquivo de entrada contendo as cidades e apólices. |
| `docker-compose.yml` | Arquivo declarativo de orquestração dos contêineres do projeto. |
| `requirements.txt` | Lista de dependências Python do projeto. |

---

## Subida do Ambiente

1. Abra um terminal e navegue até o diretório raiz do projeto (onde está o `docker-compose.yml`).
2. Execute o comando:

```bash
docker compose up -d
```

A saída esperada será semelhante a:

```text
[+] up 6/6
 ✔ Network atividade_03_default Created
 ✔ Volume atividade_03_pgdata   Created
 ✔ Container prefect-postgres   Healthy
 ✔ Container prefect-server     Healthy
 ✔ Container prefect-init       Exited
 ✔ Container prefect-worker     Started
```

3. Para confirmar os serviços ativos (`postgres`, `prefect-server` e `prefect-worker`), execute:

```bash
docker compose ps
```

---

## Configuração na Prefect UI

> **Atenção:** Antes de executar um flow, é obrigatório configurar o **Block** e a **Automation** descritos abaixo.

### 1. Deployments

Na área **Deployments**, você encontrará os dois deployments criados pelo `deploy.py`:

* **`calango_agro_seguro_parametrico`** — deployment referente ao flow de `calango_agro.py`.
* **`calango_agro_seguro_indenizacao`** — deployment referente ao flow de `indenizacao.py`.

### 2. Blocks

Para a execução do deployment de coleta climática, é necessário criar um Block do tipo **Secret**:

* **Nome:** `api-key-clima`
* **Valor:** sua `api_key` do OpenWeather ([https://home.openweathermap.org/api_keys](https://home.openweathermap.org/api_keys))

> **Observação:** Sem a criação desta *secret*, a execução do fluxo irá falhar.

### 3. Automations

Para que o `pipeline-indenizacao` seja disparado automaticamente assim que o `pipeline-seguro-parametrico` finalizar com sucesso, configure uma **Automation**:

Acesse o menu **Automations** → **Add Automation** e preencha:

* **Trigger**
  * **Trigger Template:** `Flow run state`
  * **Flows:** `pipeline-seguro-parametrico`
  * **Deployments:** `calango_agro_seguro_parametrico`
  * **Flow Run:** `Completed` (`Enters` → `Completed`)
  * Clique em **Next**
* **Actions**
  * **Action Type:** `Run a deployment`
  * **Deployment To Run:** `pipeline-indenizacao > calango_agro_seguro_indenizacao`
  * Clique em **Next**
* **Details**
  * **Automation Name:** `Indenização`
  * Clique em **Save**

---

## Flows da Pipeline

A pipeline é composta por dois flows:

### `pipeline-seguro-parametrico`
* Executado via *schedule* configurado para **todos os dias às 06:00**.
* Lê as informações de municípios e apólices em `dados/carteira.csv`.
* Gera o arquivo `dados/previsoes_e_temperatura.json` com a quantidade de chuvas, previsões e temperaturas retornadas para cada cidade.
* Para os dados de temperatura, consulta as APIs **Open-Meteo** e **OpenWeather**.

### `pipeline-indenizacao`
* Consome os dados gerados pelo flow anterior e imprime nos logs os itens classificados em:
  * `INDENIZAÇÃO`
  * `CONFERÊNCIA MANUAL`
  * `ALERTA`
* Ao final, exibe também um resumo consolidado no log, por exemplo:

```text
Resumo -> Indenizações: 3 | Alertas: 0 | Conferência manual: 8
```