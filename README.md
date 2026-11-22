# causal-inference
A repo to contain my causal inference projects

# Repo Structure
```
causal-inference/
├── data/
│   ├── raw/                      <-- (Untouched, messy CSVs go here)
│   └── processed/                <-- (Clean files go here)
├── notebooks/
│   ├── dev/                      <-- (Scratch/development notebooks)
│   └── examples/                 <-- (Example/demo notebooks)
├── src/
│   ├── config/                   <-- (Constants, shared setup files)
│   ├── ingestion/                <-- (Ingestion functions: fetching, downloading)
│   ├── preprocessing/            <-- (Cleaning functions: formatting, joining, Arrow bridge)
│   ├── models/
│   │   └── synthetic_control/    <-- (SCM models)
│   └── utils/
│       ├── spark_utils/          <-- (Local Spark session setup)
│       └── scm_utils/            <-- (Model helpers)
└── tests/
    └── unit/                     <-- (Unit tests)
```

# Data Sources
| Source | Module | Status |
|---|---|---|
| [FRED](https://fred.stlouisfed.org/docs/api/fred/) (economic covariates) | `src/ingestion/fred_api_ingestion.py` | Done |
| [NOAA CPC](https://ftp.cpc.ncep.noaa.gov/htdocs/degree_days/weighted/) (heating/cooling degree days) | `src/ingestion/noaa_file_ingestion.py` | Nearly done |
| [EIA](https://www.eia.gov/opendata/documentation.php) (energy generation, natural gas prices) | `src/ingestion/eia_api_ingestion.py` | Done (simplified pipeline) |
| [EPA CAMPD](https://www.epa.gov/power-sector/cam-api-portal) (carbon emissions) | `src/ingestion/campd_api_ingestion.py` | Not started |

The EIA pipeline here is a simplified version. The full-featured build is in the separate [eia-data-ingestion](https://github.com/jadonc121/eia-data-ingestion) repo.

Working calls for regenerating each raw dataset (FRED, NOAA, EIA; CAMPD in progress) are in [notebooks/examples/run_data_ingestion_pipelines.ipynb](notebooks/examples/run_data_ingestion_pipelines.ipynb).
