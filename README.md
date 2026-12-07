# OceanPulse 🌊



## Project Overview



OceanPulse is a Data Lakehouse project designed to support the monitoring and analysis of apparent fishing activity using Automatic Identification System (AIS) data.



The project uses Global Fishing Watch's Apparent Fishing Effort dataset to explore fishing activity patterns and support maritime monitoring, with a geographical focus on Tunisian maritime waters.



**Main beneficiary:** DGPA Tunisia.



## Objectives



- Ingest large-scale AIS apparent fishing effort data.

- Build a scalable Data Lakehouse architecture.

- Store raw, cleaned, and aggregated datasets.

- Analyze fishing activity over time and across maritime areas.

- Produce analytical indicators and visualizations.



## Architecture



OceanPulse follows the Medallion Architecture:



- **Bronze:** Raw source data.

- **Silver:** Cleaned and validated data.

- **Gold:** Aggregated analytical datasets.



## Technology Stack



| Component | Technology |

|---|---|

| Programming | Python |

| Object Storage | SeaweedFS |

| Storage API | S3-compatible API |

| Containers | Docker |

| Data Processing | Pandas, PyArrow |

| Data Format | Parquet |

| Interactive Analysis | Jupyter |

| Version Control | Git |



## Project Structure



```text

OceanPulse/

├── config/

│   └── seaweedfs/

├── data/

├── docker/

│   └── seaweedfs/

├── docs/

├── notebooks/

├── scripts/

├── src/

├── tests/

├── .env.example

├── .gitignore

├── README.md

└── requirements.txt

```



## Getting Started



### 1. Clone the repository



```bash

git clone YOUR_REPOSITORY_URL

cd OceanPulse

```



### 2. Create a virtual environment



```bash

python -m venv .venv

```



Activate it on Windows:



```powershell

.venv\\Scripts\\Activate.ps1

```



### 3. Install dependencies



```bash

pip install -r requirements.txt

```



### 4. Configure environment variables



```powershell

Copy-Item .env.example .env

```



Edit `.env` with your SeaweedFS S3 credentials.



### 5. Launch SeaweedFS



```bash

docker compose -f docker/seaweedfs/docker-compose.yml up -d

```



### 6. Verify the services



- Master: http://localhost:9333

- Filer: http://localhost:8888

- S3 API: http://localhost:8333



## Storage Buckets



The following S3 buckets are used:



- `oceanpulse-bronze`

- `oceanpulse-silver`

- `oceanpulse-gold`



## Project Status



**Phase 0 — Infrastructure and Environment Setup**



- Docker infrastructure deployed.

- SeaweedFS services verified.

- S3 authentication tested.

- Storage buckets created.

- Python upload and download tested.

- Dependencies configured.



Further development will cover dataset inspection, ingestion, transformation, and analytical processing.



## Dataset



Source: Global Fishing Watch — Apparent Fishing Effort.



The dataset's geographical coverage and suitability for the Tunisian maritime study area will be verified during dataset inspection.



## License and Data Attribution



The Global Fishing Watch dataset is subject to its own licensing terms. Refer to the original dataset documentation before redistribution or publication.



---



**OceanPulse — Turning maritime data into actionable insights.**

