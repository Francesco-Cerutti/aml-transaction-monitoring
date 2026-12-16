# Transaction monitoring antiriciclaggio su Databricks

Prototipo di sistema di transaction monitoring AML: dai file di transazioni grezzi a una coda di alert spiegati per gli analisti.

> Stato: settimana 1 di 6 — ingestion, silver e controlli di qualità.

## Il problema

<!-- 3-4 frasi: cosa fa un team Anti Financial Crime, perché le regole classiche producono tanti falsi positivi, cosa vuoi dimostrare. -->

## Dati

| Fase | Dataset | Reale o sintetico |
| --- | --- | --- |
| 1 | [IBM Transactions for AML, HI-Small](https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml) (CDLA-Sharing-1.0) | Sintetico |
| 2 | [Elliptic](https://www.kaggle.com/ellipticco/elliptic-data-set) | Reale (Bitcoin) |
| 3 | [OpenSanctions](https://www.opensanctions.org/) (CC BY-NC 4.0) | Reale (liste) |

I dati non sono nel repo: si scaricano dai link sopra.

<!-- Dopo il notebook 03: cosa hai scoperto nei dati (5-6 punti con numeri). -->

## Architettura

Tabelle Delta su Databricks a tre livelli (medallion architecture):

- `bronze_transactions`: il CSV così com'è, tutto stringa
- `silver_transactions`: tipi corretti, id conto = banca + conto, id transazione, duplicati esatti rimossi
- `dq_report`: esito dei controlli di qualità a ogni esecuzione
- gold (settimane 2-3): feature per conto, alert, motivi SHAP

## Controlli di qualità

| Controllo | Gravità | Cosa verifica |
| --- | --- | --- |
| `not_null:*` | error | Campi chiave presenti |
| `timestamp_parsabile` | error | Data e ora convertibili |
| `etichetta_0_1` | error | Etichetta solo 0 o 1 |
| `importi_positivi` | warning | Importi maggiori di zero |
| `righe_duplicate` | warning | Transazioni identiche ripetute |
| `formati_pagamento_attesi` | warning | Nessun formato di pagamento sconosciuto |
| `stessa_valuta_stesso_importo` | warning | Stessa valuta, stesso importo pagato e ricevuto |

Un controllo `error` fallito ferma la pipeline prima di scrivere il silver.

## Come eseguirlo

1. Account gratuito su [Databricks Free Edition](https://www.databricks.com/learn/free-edition)
2. In Databricks: **Workspace → Create → Git folder**, incolla l'URL di questo repo
3. Esegui `notebooks/00_setup`, carica `HI-Small_Trans.csv` nel volume `raw`, poi `01_bronze`, `02_silver`, `03_esplorazione`

### Test in locale

```bash
python -m venv .venv && source .venv/bin/activate   # su Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
pytest
```

## Risultati e limiti

<!-- Settimane 3-5. -->
