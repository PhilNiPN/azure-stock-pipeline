# Azure Deployment Guide: Stock Data Pipeline

## Executive Summary

This document details the end-to-end Azure deployment of a containerized stock data pipeline that orchestrates daily ETL workflows with Apache Airflow, persists technical indicators in PostgreSQL, and visualizes market data through an interactive Streamlit dashboard. The pipeline was migrated from a local Docker Compose environment to Azure Container Instances (ACI), prioritizing simplicity, cost efficiency, and rapid iteration for portfolio demonstration.

**What you'll see:**
- **Live Airflow UI** (`http://<public-ip>:8080`) – Monitor DAG runs, task logs, and incremental data processing with three DAG options
- **Streamlit Dashboard** (`http://<public-ip>:8501`) – Interactive candlestick charts with technical indicators (MACD, RSI, Bollinger Bands, EMAs)
- **PostgreSQL** – Containerized database storing historical price metrics and Airflow metadata
- **Azure Container Registry** – Private registry hosting three custom images (Airflow with embedded ETL code, standalone ETL, Frontend)

**Core features:** Three DAG strategies (sequential, parallel, bootstrap), incremental processing, TaskFlow API with dynamic task mapping, dual ETL architecture (embedded + standalone), shared volume state coordination, public HTTP endpoints, ephemeral storage.

---

## Architecture Overview

### Component Diagram

![component-diagram](container_architecture.png)


### Design Rationale: Why Azure Container Instances?

| Aspect | ACI (Chosen) | Azure Container Apps (ACA) | Azure Kubernetes Service (AKS) |
|--------|--------------|----------------------------|--------------------------------|
| **Complexity** | ✅ Minimal – YAML descriptor + CLI | Moderate – Dapr, revisions, ingress | High – cluster mgmt, networking, RBAC |
| **Cost (free-tier)** | ✅ Pay-per-second, stop anytime | Consumption: ≈ $0 at 0 replicas. Dedicated: pay for provisioned compute | Control plane $0; pay for node pools (VMs) and storage |
| **Scaling** | Manual restart | Auto-scale to zero | Advanced HPA/VPA |
| **Use Case Fit** | ✅ Batch ETL + light web apps | Event-driven microservices | Production-grade orchestration |
| **Ops Overhead** | ✅ Very low (serverless containers) | Low (managed ingress) | High (upgrades, monitoring) |

**Chosen approach:** ACI provides the simplest migration path from `docker-compose` with near-zero operational overhead. For a portfolio project demonstrating data engineering skills, ACI eliminates Kubernetes complexity while showcasing containerization, multi-container orchestration, and cloud deployment fluency.

**See also:** [Root README](https://github.com/PhilNiPN/stock-pipeline.git) for pipeline features, local development, and testing.

---

## Dual ETL Architecture Explained

This deployment implements a **dual ETL architecture** for maximum flexibility:

### 1. **Embedded ETL Code** (Primary - Used by DAGs)
**Location:** `/opt/app` inside Airflow webserver and scheduler containers  
**Usage:** All three DAGs (sequential, dynamic, bootstrap) execute using this embedded code  
**How it works:**
- Dockerfile.airflow copies the entire `app/` directory into `/opt/app`
- DAGs import from `src.extract`, `src.transform`, `src.load`
- Executes within Airflow's Python environment
- Leverages LocalExecutor for parallel task execution

**Benefits:**
- ✅ Native Airflow integration
- ✅ No container exec overhead
- ✅ Direct access to TaskFlow API features
- ✅ Proper logging to Airflow UI

### 2. **Standalone ETL Container** (Secondary - Manual Use)
**Container name:** `etl`  
**Resources:** 1 vCPU, 1 GB RAM  
**Usage:** Manual pipeline execution via `az container exec`  
**How it works:**
- Runs `tail -f /dev/null` to stay alive
- Built from Dockerfile.app (same code as embedded)
- Awaits manual execution: `az container exec ... --exec-command "python run_pipeline.py"`

**Use cases:**
- Manual testing without triggering DAGs
- Ad-hoc data loads outside schedule
- Debugging pipeline issues independently
- Running `run_pipeline.py` directly for quick iterations

### Why Both?

| Aspect | Embedded ETL | Standalone ETL |
|--------|--------------|----------------|
| **Primary Use** | Automated DAG execution | Manual/ad-hoc runs |
| **Execution** | TaskFlow tasks | `az container exec` |
| **Logging** | Airflow UI | Container logs |
| **Overhead** | None (in-process) | Container exec latency |
| **Scheduling** | Cron/Airflow | Manual trigger |
| **Development** | Production workflow | Testing/debugging |

**Typical workflow:**
1. **Initial development:** Use standalone ETL container for quick tests
2. **Production:** Switch to DAG execution (embedded ETL)
3. **Troubleshooting:** Fall back to standalone ETL for debugging

**Note:** The standalone ETL container is **NOT** used by any DAG—it's purely for manual operations. This design keeps the Airflow orchestration clean while providing an escape hatch for direct pipeline execution.

---

## DAG Architecture: Three Orchestration Strategies

The pipeline provides **three DAG options** in `/dags/` to handle different use cases:

### 1. **stock_pipeline_dag** (Sequential Processing)
**File:** `dags/stock_pipeline_dag.py`  
**Schedule:** `@daily`  
**Use case:** Stable, predictable execution for small ticker lists

**Architecture:**
```
extract_stock_data → transform_stock_data → load_stock_data 
→ cleanup_temp_files → validate_pipeline_execution
```

**Characteristics:**
- Processes all tickers together in each task
- Simpler dependency graph
- One failure stops the entire pipeline
- Suitable for 3-5 tickers
- Lower parallelism (tasks run sequentially)

**Data flow:** Parquet files in `/tmp/pipeline_data/` shared via XCom metadata

---

### 2. **stock_pipeline_dynamic_dag** (Parallel Processing) 
**File:** `dags/stock_pipeline_dynamic_dag.py`  
**Schedule:** `@daily`  
**Use case:** Production workloads with many tickers

**Architecture:**
```
generate_ticker_tasks
↓
[extract_ticker_data] (dynamically mapped per ticker)
↓
[transform_ticker_data] (dynamically mapped per ticker)
↓
[load_ticker_data] (dynamically mapped per ticker)
↓
cleanup_temp_files → validate_pipeline_execution
```

**Characteristics:**
- **Dynamic task mapping** via Airflow 2.9.3 `.expand()` operator
- **Parallel ticker processing** – each ticker gets independent task instances
- **Error isolation** – failed tickers don't block successful ones
- **Per-ticker incremental ranges** – handles different data ages gracefully
- **SQL injection protection** – validates table names before execution
- **Backfill detection** – automatically identifies historical gaps

**Key improvements over sequential:**
- Scales to 10+ tickers without DAG changes
- Partial failures don't stop the pipeline
- Better observability (per-ticker logs)
- Optimized for Airflow LocalExecutor parallelism

**Date range logic:**
```python
# Per-ticker incremental processing
start_date = max(ticker_date) + 1 day
end_date = execution_date

# Automatic backfill if historical gap > 20 days
if latest_date < (execution_date - 20 days):
    start_date = execution_date - max(20, lookback_days)
```

---

### 3. **bootstrap_stock_data_dag** (One-Time Historical Load)
**File:** `dags/bootstrap_stock_data_dag.py`  
**Schedule:** `None` (manual trigger only)  
**Use case:** Initial data population

**Architecture:**
```
[extract_{ticker}] (one task per ticker)
↓
[transform_{ticker}] (one task per ticker)
↓
[load_{ticker}] (one task per ticker)
↓
aggregate_results → validation
```

**Characteristics:**
- **Fixed date range:** 2019-01-01 to yesterday (hardcoded)
- **No incremental logic** – always fetches full history
- **Rate limiting protection** – 1-second delay between tickers
- **Manual trigger only** – prevents accidental re-runs
- **Per-ticker batching** – isolates failures like dynamic DAG

**Usage:**
```bash
# Trigger via Airflow UI or CLI
airflow dags trigger bootstrap_stock_data_dag

# After successful run, pause/delete this DAG
airflow dags pause bootstrap_stock_data_dag
```

**When to use:**
1. **First deployment** – populate database before enabling daily DAGs
2. **Adding new tickers** – bootstrap history for new symbols
3. **Database reset** – re-populate after data loss

**Note:** After bootstrap completes, switch to `stock_pipeline_dynamic_dag` for daily updates.

---

### DAG Comparison Matrix

| Feature | Sequential DAG | Dynamic DAG ⭐ | Bootstrap DAG |
|---------|----------------|---------------|---------------|
| **Parallelism** | Low (task-level) | High (ticker-level) | High (ticker-level) |
| **Error Handling** | All-or-nothing | Partial success supported | Partial success supported |
| **Scalability** | 3-5 tickers | 10+ tickers | Any number |
| **Incremental Processing** | ✅ Yes | ✅ Yes (per-ticker) | ❌ No (full history) |
| **Date Range** | Automatic | Automatic | Fixed (2019-01-01 to yesterday) |
| **SQL Injection Protection** | Basic | ✅ Enhanced | Basic |
| **Backfill Detection** | No | ✅ Yes | N/A |
| **Use Case** | Simple deployments | Production | One-time setup |
| **Schedule** | `@daily` | `@daily` | Manual only |

**Recommendation:** Use **bootstrap_stock_data_dag** once for initial setup, then enable **stock_pipeline_dynamic_dag** for daily operations.

---

## Cloud Resources & Cost Considerations

| Service | SKU / Tier | Purpose | Monthly Cost (Est.) | Key Limits | Why Chosen |
|---------|-----------|---------|---------------------|------------|------------|
| **Azure Container Registry** | Basic | Private image registry | ~$5 | 10 GB storage, 10 webhooks | Sufficient for 3 images (~2 GB total); admin auth simplifies deployment |
| **ACI Container Group** | 2.75 vCPU, 6.5 GB RAM total | Runtime for 5 app + 3 init containers | ~$45-65 (24/7) | No auto-scale, public IP only | Multi-container support, shared localhost networking, ephemeral volumes; includes dedicated ETL container + ETL code in Airflow |
| **Public IP** | Dynamic | HTTP access to Airflow/Streamlit | Included | Changes on restart | No load balancer needed for demo |
| **Storage (emptyDir volumes)** | Ephemeral | Postgres data, Airflow logs | Included | Lost on container group stop | Acceptable for dev; mount Azure Files for persistence |
| **Outbound Bandwidth** | Standard | Yahoo Finance API calls | ~$0.05/GB (first 5 GB free) | Rate limits apply | Minimal data transfer |

### Cost Minimization Strategies

- **Stop when not in use:** `az container stop --resource-group {{RG_NAME}} --name stock-pipeline-group` (pay only for stopped state storage, ~$0.01/day)
- **Lower CPU/memory:** Edit `aci-stock-pipeline.yaml` to reduce resource requests (e.g., Airflow scheduler: 0.25 CPU, 1 GB RAM)
- **Use Azure Free Credits:** $200 for 30 days (new accounts) covers several weeks of testing
- **Prune old images:** `az acr repository delete` to stay under ACR storage limits
- **Delete when done:** See [Cleaning Up Resources](#cleaning-up-resources)

**Dev vs Prod:** This configuration prioritizes simplicity over durability. Production deployments should use:
- Azure Database for PostgreSQL Flexible Server (automated backups, HA)
- Azure Files or persistent volumes for Airflow logs
- Private endpoints + VNet integration
- Azure Key Vault for secrets
- Application Insights for observability

---

## Security & Secrets Management

### Secrets Storage

**Current approach (dev/portfolio):**
- All secrets passed as **environment variables** in `aci-stock-pipeline.yaml` (templated via `envsubst`)
- ACR credentials retrieved dynamically via `az acr credential show`
- Database passwords, Airflow Fernet keys, admin credentials injected at deployment time

**Why this is acceptable for demo:**
- Ephemeral deployment (torn down after showcasing)
- No PII or financial data
- Access restricted to Azure account owner

**Production alternative (Key Vault):**
```yaml
environmentVariables:
  - name: POSTGRES_PASSWORD
    secureValue: # NOT plaintext
volumes:
  - name: secrets
    secret:
      postgresql-password: <base64-encoded-value>
```
Or use **Managed Identity** + Key Vault references (requires ACA/AKS for native integration).

### Network Posture

| Component | Exposure | Notes |
|-----------|----------|-------|
| Airflow UI | Public (port 8080) | Protected by username/password (see `AIRFLOW_ADMIN_*` vars) |
| Streamlit | Public (port 8501) | Read-only dashboard, no authentication |
| PostgreSQL | Internal (localhost) | Not exposed on public IP; accessible only within container group |
| ACR | Admin auth enabled | Private registry; credentials required for image pulls |

**Production hardening:**
- Deploy ACI into a **VNet subnet** with NSG rules
- Use **Azure Private Link** for ACR (block public access)
- Implement **Azure Front Door** or **Application Gateway** with WAF
- Enable **OAuth2/Entra ID** for Airflow UI authentication

---

## Prerequisites

### Required Tools

| Tool | Minimum Version | Purpose | Installation |
|------|----------------|---------|--------------|
| [Azure CLI](https://docs.microsoft.com/cli/azure/install-azure-cli) | 2.50+ | Provision resources, deploy containers | `curl -sL https://aka.ms/InstallAzureCLIDeb \| sudo bash` |
| [Docker](https://docs.docker.com/get-docker/) | 20.10+ | Build custom images locally | `docker --version` |
| [Git Bash](https://git-scm.com/downloads) (Windows) | Latest | Run deployment scripts | Included with Git for Windows |
| `envsubst` | (GNU gettext) | Template variable substitution | Pre-installed on Git Bash / Linux / macOS |

### Azure Subscription & Permissions

1. **Active Azure subscription** with Owner or Contributor role
2. **Required resource providers registered:**
   ```bash
   az provider register --namespace Microsoft.ContainerInstance --wait
   az provider register --namespace Microsoft.ContainerRegistry --wait
   ```
3. **Sufficient quota:** 4 vCPU in target region (check via Azure Portal → Subscriptions → Usage + quotas)

### Environment Variables

Copy `/env.example` to `.env` in the repository root and populate all values:

```bash
cp env.example .env
nano .env  # or use your preferred editor
```

**Required variables:**

| Variable | Example | Description |
|----------|---------|-------------|
| `AZURE_SUBSCRIPTION_ID` | `12345678-1234-...` | Azure subscription ID (find via `az account show`) |
| `AZURE_LOCATION` | `eastus` | Azure region (use `az account list-locations -o table`) |
| `AZURE_RESOURCE_GROUP` | `rg-stock-pipeline` | Name for the resource group (will be created) |
| `AZURE_ACR_NAME` | `acrstockpipeline` | Globally unique registry name (5-50 lowercase alphanumeric) |
| `DNS_NAME_LABEL` | `mystockapp` | DNS label for public IP (optional; `<label>.<region>.azurecontainer.io`) |
| `POSTGRES_USER` | `stockuser` | PostgreSQL superuser |
| `POSTGRES_PASSWORD` | `SecureP@ss123!` | PostgreSQL password (16+ chars recommended) |
| `POSTGRES_DB` | `stockdb` | Database name for ETL data |
| `AIRFLOW_USER` | `airflow` | Airflow metadata DB user |
| `AIRFLOW_PASSWORD` | `AirflowPass456!` | Airflow metadata DB password |
| `AIRFLOW_DB` | `airflow` | Airflow metadata database |
| `AIRFLOW_ADMIN_USERNAME` | `admin` | Airflow web UI login |
| `AIRFLOW_ADMIN_PASSWORD` | `AdminPass789!` | Airflow web UI password |
| `AIRFLOW_ADMIN_EMAIL` | `you@example.com` | Airflow admin email |
| `AIRFLOW_FERNET_KEY` | (see below) | Encryption key for Airflow connections |
| `AIRFLOW_SECRET_KEY` | (see below) | Flask secret key for web sessions |
| `TICKERS` | `AAPL,MSFT,NVDA` | Comma-separated stock tickers |
| `START_DATE` | `2019-01-01` | Historical data start date (YYYY-MM-DD) |
| `END_DATE` | *(leave empty)* | End date (empty = today) |
| `INTERVAL` | `1d` | Data interval (`1d`, `1wk`, `1mo`) |

**Generate Airflow keys:**
```bash
# Fernet key (must be base64-encoded 32-byte value)
python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# Secret key (any random 32+ character string)
python3 -c "import secrets; print(secrets.token_urlsafe(32))"
```

**Security note:** Never commit `.env` to version control. The provided `.env.example` contains placeholder values only.

---

## Deployment Options

### Option A: One-Command Deployment (Recommended)

For first-time setup, run all scripts sequentially:

```bash
# 1. Authenticate and set subscription context
az login

# 2. Provision Azure resources (RG + ACR)
cd azure
bash resource_setup.sh

# 3. Build and push Docker images to ACR
bash build_and_push.sh

# 4. Deploy multi-container group to ACI
bash deploy.sh

# Expected output:
# Deployment Complete!
# Airflow UI: http://XXX.XXX.XXX.XXX:8080
# Streamlit Dashboard: http://XXX.XXX.XXX.XXX:8501

bash az container exec -g rg-stock-pipeline -n stock-pipeline-group --container-name airflow-webserver --exec-command "python /opt/app/setup_airflow_variables.py"
```

**Wait time:** ~5-10 minutes for first deployment (image pulls, DB init, Airflow migration).

---

### Option B: Step-by-Step CLI Deployment

For granular control or troubleshooting:

#### Step 1: Authenticate to Azure
```bash
az login --use-device-code  # Opens browser for authentication
az account set --subscription "{{SUBSCRIPTION_ID}}"
az account show  # Verify correct subscription
```

#### Step 2: Create Resource Group
```bash
az group create \
  --name "{{RG_NAME}}" \
  --location "{{LOCATION}}"
```

#### Step 3: Create Azure Container Registry
```bash
az acr create \
  --name "{{ACR_NAME}}" \
  --resource-group "{{RG_NAME}}" \
  --location "{{LOCATION}}" \
  --sku Basic \
  --admin-enabled true
```

Retrieve login server:
```bash
ACR_LOGIN_SERVER=$(az acr show --name "{{ACR_NAME}}" --query loginServer -o tsv)
echo $ACR_LOGIN_SERVER  # e.g., acrstockpipeline.azurecr.io
```

#### Step 4: Build and Push Images

```bash
# Authenticate Docker to ACR
az acr login --name "{{ACR_NAME}}"

# Build images (run from repository root)
docker build -t $ACR_LOGIN_SERVER/stock-pipeline-airflow:latest -f Dockerfile.airflow .
docker build -t $ACR_LOGIN_SERVER/stock-pipeline-etl:latest -f Dockerfile.app .
docker build -t $ACR_LOGIN_SERVER/stock-pipeline-frontend:latest -f Dockerfile.frontend .

# Push to ACR
docker push $ACR_LOGIN_SERVER/stock-pipeline-airflow:latest
docker push $ACR_LOGIN_SERVER/stock-pipeline-etl:latest
docker push $ACR_LOGIN_SERVER/stock-pipeline-frontend:latest
```

Verify images:
```bash
az acr repository list --name "{{ACR_NAME}}" --output table
```

#### Step 5: Generate Deployment Descriptor

```bash
# Export ACR credentials for envsubst
export ACR_LOGIN_SERVER=$(az acr show --name "{{ACR_NAME}}" --query loginServer -o tsv)
export ACR_USERNAME=$(az acr credential show --name "{{ACR_NAME}}" --query username -o tsv)
export ACR_PASSWORD=$(az acr credential show --name "{{ACR_NAME}}" --query passwords[0].value -o tsv)

# Source .env variables
set -a; source .env; set +a

# Generate templated YAML
envsubst < azure/aci-stock-pipeline.yaml > azure/aci-stock-pipeline-generated.yaml

# Review generated file (check for missing variables)
cat azure/aci-stock-pipeline-generated.yaml
```

#### Step 6: Deploy Container Group

```bash
az container create \
  --resource-group "{{RG_NAME}}" \
  --file azure/aci-stock-pipeline-generated.yaml
```

Monitor deployment:
```bash
az container show \
  --resource-group "{{RG_NAME}}" \
  --name stock-pipeline-group \
  --query "{Status:instanceView.state, IP:ipAddress.ip}" \
  --output table
```

#### Step 7: Retrieve Public Endpoints

```bash
PUBLIC_IP=$(az container show \
  --resource-group "{{RG_NAME}}" \
  --name stock-pipeline-group \
  --query ipAddress.ip -o tsv)

echo "Airflow UI: http://$PUBLIC_IP:8080"
echo "Streamlit Dashboard: http://$PUBLIC_IP:8501"
```

#### Step 8: Setup airflow variables

```bash
az container exec -g rg-stock-pipeline -n stock-pipeline-group --container-name airflow-webserver --exec-command "python /opt/app/setup_airflow_variables.py"
```
---

## Build & Release Pipeline (CI/CD)

### Image Tagging Strategy

| Environment | Tag Pattern | Example |
|-------------|-------------|---------|
| Development | `latest` | `acrstockpipeline.azurecr.io/stock-pipeline-airflow:latest` |
| Staging | `sha-<git-sha>` | `acrstockpipeline.azurecr.io/stock-pipeline-airflow:sha-a1b2c3d` |
| Production | `v<semver>` | `acrstockpipeline.azurecr.io/stock-pipeline-airflow:v1.2.0` |

### GitHub Actions Workflow Example

Create `.github/workflows/azure-deploy.yml`:

```yaml
name: Build and Deploy to ACI

on:
  push:
    branches: [main]
  workflow_dispatch:

env:
  ACR_NAME: acrstockpipeline  # Replace with your registry name
  RG_NAME: rg-stock-pipeline
  CONTAINER_GROUP: stock-pipeline-group

jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      
      - name: Azure Login
        uses: azure/login@v1
        with:
          creds: ${{ secrets.AZURE_CREDENTIALS }}  # JSON service principal
      
      - name: Build and push images
        run: |
          az acr login --name $ACR_NAME
          ACR_LOGIN_SERVER=$(az acr show --name $ACR_NAME --query loginServer -o tsv)
          
          docker build -t $ACR_LOGIN_SERVER/stock-pipeline-airflow:latest -f Dockerfile.airflow .
          docker build -t $ACR_LOGIN_SERVER/stock-pipeline-etl:latest -f Dockerfile.app .
          docker build -t $ACR_LOGIN_SERVER/stock-pipeline-frontend:latest -f Dockerfile.frontend .
          
          docker push $ACR_LOGIN_SERVER/stock-pipeline-airflow:latest
          docker push $ACR_LOGIN_SERVER/stock-pipeline-etl:latest
          docker push $ACR_LOGIN_SERVER/stock-pipeline-frontend:latest
  
  deploy:
    needs: build
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      
      - name: Azure Login
        uses: azure/login@v1
        with:
          creds: ${{ secrets.AZURE_CREDENTIALS }}
      
      - name: Restart container group (pull new images)
        run: |
          az container restart \
            --resource-group $RG_NAME \
            --name $CONTAINER_GROUP
```

**Setup:**
1. Create Azure service principal: `az ad sp create-for-rbac --name "github-actions-sp" --role contributor --scopes /subscriptions/{{SUBSCRIPTION_ID}}/resourceGroups/{{RG_NAME}} --sdk-auth`
2. Copy JSON output to GitHub Secrets as `AZURE_CREDENTIALS`
3. Push to `main` branch to trigger workflow

---

## Application Configuration

### Airflow Settings

| Setting | Value | Purpose |
|---------|-------|---------|
| **Executor** | `LocalExecutor` | Enables parallel task execution with Postgres backend (no Redis/Celery needed) |
| **Database URL** | `postgresql+psycopg2://airflow:***@localhost:5432/airflow` | Airflow metadata storage |
| **Webserver Port** | `8080` | Exposed on container group public IP |
| **Fernet Key** | (from `.env`) | Encrypts Airflow connections and variables |
| **Secret Key** | (from `.env`) | Flask session signing |
| **Load Examples** | `False` | Disables Airflow example DAGs |
| **DAGs Paused at Creation** | `False` | Auto-starts DAGs on deployment |

**Airflow Variables (set via UI or CLI):**
```bash
# Via CLI (inside Airflow container)
az container exec \
  --resource-group "{{RG_NAME}}" \
  --name stock-pipeline-group \
  --container-name airflow-webserver \
  --exec-command "airflow variables set TICKERS 'AAPL,MSFT,NVDA'"
```

| Variable | Example | Description |
|----------|---------|-------------|
| `TICKERS` | `AAPL,MSFT,NVDA` | Comma-separated stock symbols |
| `INTERVAL` | `1d` | yfinance interval (1m, 5m, 1d, 1wk) |
| `LOOKBACK_DAYS` | `30` | Default historical window if no data exists |
| `TABLE_NAME` | `price_metrics` | Target PostgreSQL table |
| `EMA_SPANS` | `[9,20,50]` | JSON array of EMA periods |
| `VOLATILITY_WINDOW` | `21` | Rolling window for volatility calc |
| `INCLUDE_MACD` | `True` | Enable MACD indicator (boolean) |
| `INCLUDE_BOLLINGER_BANDS` | `True` | Enable Bollinger Bands (boolean) |
| `INCLUDE_RSI` | `True` | Enable RSI indicator (boolean) |
| `MACD_PARAMS` | `[12,26,9]` | JSON array: [fast, slow, signal] periods |
| `BB_PARAMS` | `[20,2.0]` | JSON array: [window, num_std] for Bollinger Bands |
| `RSI_WINDOW` | `14` | RSI calculation window (periods) |

### Streamlit Configuration

| Setting | Value | Purpose |
|---------|-------|---------|
| **Port** | `8501` | Exposed on container group public IP |
| **Database URL** | `postgresql://{{POSTGRES_USER}}:***@localhost:5432/{{POSTGRES_DB}}` | Connects to local Postgres container |
| **Health Check** | None (ACI doesn't support native health probes) | Monitor via `az container logs` |
| **Cache TTL** | 120 seconds | Reduces query load for ticker/date filters |

**Access:** Navigate to `http://<public-ip>:8501` in browser. No authentication required (read-only access).

**Interactive Features:**
- **Sidebar controls:** Ticker selection, date range picker, indicator toggles
- **Technical indicators:** Checkboxes for EMA 9/20/50, MACD, Bollinger Bands, RSI
- **EMA line width slider:** Adjustable line thickness (1-5)
- **Collapsible help panel:** Indicator explanations and interpretation guidance
- **Color-coded metrics:** Bullish/bearish signals with Unicode arrows (▲/▼)
- **Multi-panel charts:** Dynamically adjusts layout based on selected indicators
- **Unified hover:** Synchronized crosshair across all chart panels

### Database Connection Pattern

All containers connect to PostgreSQL via **localhost** (shared container group network):

```python
# Environment-based connection (used in ETL and frontend)
DB_URL = f"postgresql+psycopg2://{os.getenv('POSTGRES_USER')}:{os.getenv('POSTGRES_PASSWORD')}@localhost:5432/{os.getenv('POSTGRES_DB')}"
```

**Schema:** The `price_metrics` table is created by the `sql-init` container with the following structure:
- Primary key: `(ticker, date)`
- Columns: `date`, `ticker` (VARCHAR(16)), OHLCV fields, `adj_close`, `return`, `volatility`, EMAs (9, 20, 50), MACD indicators, Bollinger Bands, RSI
- Indexes: `idx_price_metrics_ticker_date`, `idx_price_metrics_date`
- See `aci-stock-pipeline.yaml` lines 62-90 for full DDL.

---

## Observability & Operations

### Logs

**View container logs:**
```bash
# Airflow webserver logs
az container logs \
  --resource-group "{{RG_NAME}}" \
  --name stock-pipeline-group \
  --container-name airflow-webserver \
  --tail 100

# Airflow scheduler logs (task execution)
az container logs \
  --resource-group "{{RG_NAME}}" \
  --name stock-pipeline-group \
  --container-name airflow-scheduler \
  --tail 100

# PostgreSQL logs
az container logs \
  --resource-group "{{RG_NAME}}" \
  --name stock-pipeline-group \
  --container-name db

# Streamlit logs
az container logs \
  --resource-group "{{RG_NAME}}" \
  --name stock-pipeline-group \
  --container-name frontend

# ETL container logs (manual execution)
az container logs \
  --resource-group "{{RG_NAME}}" \
  --name stock-pipeline-group \
  --container-name etl
```

**Stream logs in real-time:**
```bash
az container logs \
  --resource-group "{{RG_NAME}}" \
  --name stock-pipeline-group \
  --container-name airflow-scheduler \
  --follow
```

**Airflow task logs:** Available in Airflow UI → DAGs → Task Instances → Log.

### Health Checks

ACI container groups don't support native health probes. Monitor via:

1. **Container state:**
   ```bash
   az container show \
     --resource-group "{{RG_NAME}}" \
     --name stock-pipeline-group \
     --query "containers[].{Name:name, State:instanceView.currentState.state}" \
     --output table
   ```

2. **HTTP endpoint checks:**
   ```bash
   curl -I http://<public-ip>:8080/health  # Airflow
   curl -I http://<public-ip>:8501  # Streamlit
   ```

3. **Database connectivity:**
   ```bash
   az container exec \
     --resource-group "{{RG_NAME}}" \
     --name stock-pipeline-group \
     --container-name db \
     --exec-command "pg_isready -U {{POSTGRES_USER}}"
   ```

### Common Troubleshooting

| Symptom | Probable Cause | Fix |
|---------|----------------|-----|
| **Container group stuck in "Creating"** | Image pull auth failure | Verify ACR credentials: `az acr credential show --name {{ACR_NAME}}` |
| **Airflow UI shows 502 Bad Gateway** | Webserver container not ready | Check logs: `az container logs ... --container-name airflow-webserver`; wait 2-3 min for init |
| **No data in Streamlit dashboard** | DAGs not triggered | First run `bootstrap_stock_data_dag` manually, then enable `stock_pipeline_dynamic_dag` for daily updates. Or use standalone ETL: `az container exec ... --container-name etl --exec-command "python run_pipeline.py"` |
| **Which DAG should I use?** | Confusion about DAG options | Use `bootstrap_stock_data_dag` once for initial setup, then use `stock_pipeline_dynamic_dag` (parallel) for production |
| **Want to test ETL without DAG?** | Need manual pipeline run | Use standalone ETL container: `az container exec ... --container-name etl --exec-command "python run_pipeline.py"` |
| **"Connection refused" in scheduler logs** | Postgres not ready | Review `sql-init` and `db` container logs; ensure `pg_isready` succeeds |
| **envsubst variables missing (e.g., `$POSTGRES_USER`)** | `.env` not sourced | Re-run: `set -a; source .env; set +a` before `envsubst` |
| **ACI quota exceeded** | Insufficient vCPU quota in region | Check quota: Azure Portal → Subscriptions → Usage + quotas; request increase or try another region |
| **Yahoo Finance rate limit** | Too many API calls | Reduce tickers or increase `LOOKBACK_DAYS` to minimize daily API hits |

**Restart a single container** (not natively supported in ACI; restart entire group):
```bash
az container restart --resource-group "{{RG_NAME}}" --name stock-pipeline-group
```

**Execute commands in running container:**
```bash
# Interactive shell
az container exec \
  --resource-group "{{RG_NAME}}" \
  --name stock-pipeline-group \
  --container-name airflow-webserver \
  --exec-command "/bin/bash"

# One-off command (e.g., trigger DAG)
az container exec \
  --resource-group "{{RG_NAME}}" \
  --name stock-pipeline-group \
  --container-name airflow-scheduler \
  --exec-command "airflow dags trigger stock_pipeline_dag"

# Manual ETL execution (standalone container)
az container exec \
  --resource-group "{{RG_NAME}}" \
  --name stock-pipeline-group \
  --container-name etl \
  --exec-command "python run_pipeline.py"
```

---

## Screenshots (Evidence)

> **Note:** Replace placeholder paths with actual screenshots stored in `/azure/assets/`.

### Airflow UI – DAGs Page
![Airflow DAGs](./assets/airflow-dags-page.png)
*Caption: Three DAGs available: `stock_pipeline_dag` (sequential), `stock_pipeline_dynamic_dag` (parallel - recommended), and `bootstrap_stock_data_dag` (one-time setup).*

### Airflow UI – Task Graph View
![Airflow Graph](./assets/airflow-graph-view.png)
*Caption: TaskFlow DAG dependencies. Sequential DAG: extract → transform → load → cleanup → validate. Dynamic DAG uses mapped tasks with `.expand()` for parallel execution.*

### Streamlit Dashboard – Candlestick Chart
![Streamlit Candlestick](./assets/streamlit-candlesticks.png)
*Caption: Interactive chart showing NVDA price action with EMA overlays, MACD, RSI, and Bollinger Bands.*

### Streamlit Dashboard – Technical Indicators Summary
![Streamlit Metrics](./assets/streamlit-metrics.png)
*Caption: Real-time RSI, MACD, Bollinger Band position, and volatility metrics.*

### Azure Portal – Container Group Overview
![ACI Overview](./assets/aci-containers-group.png)
*Caption: Multi-container group with public IP, 5 application containers + 3 init containers, 2.75 vCPU total allocation. Includes standalone ETL container (manual use) + ETL code embedded in Airflow containers.*

### Azure Portal – Container Logs
![ACI Logs](./assets/aci-logs.png)
*Caption: Live logs from Airflow scheduler showing successful DAG execution.*

### Azure Portal – Container Registry
![ACR Repositories](./assets/acr-repositories.png)
*Caption: Three custom images in Azure Container Registry with `latest` tags.*

---

## Cleaning Up Resources

To avoid ongoing charges, delete all Azure resources when done:

### Safe Teardown (Preserves ACR Images)

```bash
# Stop container group (minimal cost while stopped)
az container stop --resource-group "{{RG_NAME}}" --name stock-pipeline-group

# Delete container group only
az container delete \
  --resource-group "{{RG_NAME}}" \
  --name stock-pipeline-group \
  --yes
```

### Complete Deletion (No Charges)

```bash
# Delete entire resource group (ACR + container group + all resources)
az group delete \
  --name "{{RG_NAME}}" \
  --yes \
  --no-wait

# Verify deletion (wait ~2-5 minutes)
az group exists --name "{{RG_NAME}}"  # Should return "false"
```

### What Gets Deleted vs Preserved

| Resource | Deleted? | Preserved? | Notes |
|----------|----------|------------|-------|
| **Container group** | ✅ | – | All containers, volumes (emptyDir), logs |
| **PostgreSQL data** | ✅ | – | Stored in emptyDir volume (ephemeral) |
| **Airflow metadata** | ✅ | – | Stored in Postgres (lost with container group) |
| **ACR images** | ✅ (if RG deleted) | ❌ | Preserve by deleting container group only |
| **Public IP** | ✅ | – | Dynamic IP address released |
| **Resource group** | ✅ | – | All contained resources deleted |

**Data backup:** If you need to preserve data, export before deletion:
```bash
# Export PostgreSQL data
az container exec \
  --resource-group "{{RG_NAME}}" \
  --name stock-pipeline-group \
  --container-name db \
  --exec-command "pg_dump -U {{POSTGRES_USER}} {{POSTGRES_DB}}" > backup.sql
```

---

## Design Decisions & Trade-offs

### Why These Choices Were Made

| Decision | Rationale | Known Limitations | Production Alternative |
|----------|-----------|-------------------|----------------------|
| **Azure Container Instances** | Simplest serverless container platform; no cluster mgmt; sub-$100/mo | No auto-scaling, health probes, or load balancing | Azure Container Apps (scale-to-zero, ingress) or AKS |
| **Containerized PostgreSQL** | Eliminates Azure Database for PostgreSQL costs (~$30/mo baseline) | **Data loss on restart**; no backups, HA, or monitoring | Azure Database for PostgreSQL Flexible Server with automated backups |
| **emptyDir volumes** | Ephemeral storage included in ACI pricing | Lost on container stop/restart | Azure Files mount for durable logs/data |
| **Public IP + exposed ports** | No ingress controller needed; direct HTTP access | No TLS, WAF, or DDoS protection | Azure Front Door with custom domain + TLS |
| **Admin-enabled ACR** | Simple username/password auth for `docker pull` | Less secure than Managed Identity | Managed Identity + RBAC (requires ACA/AKS) |
| **Environment variable secrets** | No Key Vault provisioning; fast iteration | Secrets in YAML descriptor (generated file) | Key Vault + secret references or AKS secret stores |
| **LocalExecutor** | Single-node Airflow sufficient for 3-5 tickers | Limited parallelism (2-4 tasks) | CeleryExecutor with Azure Service Bus or KubernetesExecutor |
| **Dual ETL architecture** | Embedded code in Airflow (DAGs) + standalone container (manual); flexible dev/prod workflow | ETL code duplicated across 3 containers; standalone container always running (1 vCPU) | Single ETL approach: either embedded-only or container-only |
| **Three DAG strategies** | Flexibility for different use cases (sequential, parallel, bootstrap) | Slightly more complex to understand initially | Single DAG approach with conditional logic |
| **No monitoring/alerting** | Reduces complexity; logs via CLI | Manual troubleshooting only | Application Insights + Log Analytics + Azure Monitor alerts |

### Evolution to Production

To productionize this pipeline, prioritize:

1. **Persistent storage:** Migrate to Azure Database for PostgreSQL + Azure Files for logs
2. **Networking:** VNet integration + private endpoints for ACR and database
3. **Secrets management:** Azure Key Vault with Managed Identity
4. **Observability:** Application Insights (traces, metrics) + Log Analytics (centralized logs)
5. **CI/CD:** GitHub Actions with staging/prod environments + approval gates
6. **Scaling:** Move to Azure Container Apps or AKS for horizontal pod autoscaling
7. **Use dynamic DAG exclusively:** Deploy only `stock_pipeline_dynamic_dag` for production (parallel processing, error isolation)
8. **Enhanced validation:** Leverage existing three-layer validation (row count, date continuity, ticker whitelist)
9. **Disaster recovery:** Geo-redundant ACR, automated backups, multi-region deployment
10. **Cost optimization:** Azure Reservations, stop/start schedules, lower SKUs for non-prod

**Note:** The codebase already includes production-ready features like dynamic task mapping, SQL injection protection, backfill detection, and comprehensive validation—these should be emphasized in production deployments.

---

## Data Quality & Validation

The pipeline includes comprehensive **three-layer validation** in the `validate_pipeline_execution` task (implemented in `src/utils.py`):

### 1. Row Count Validation
**Purpose:** Ensure each ticker has data loaded  
**Logic:** Query `COUNT(*)` per ticker from target table  
**Failure condition:** Row count = 0 for any processed ticker  
**Output:** `{'ticker': count}` dictionary in validation metadata

### 2. Date Continuity Validation
**Purpose:** Detect gaps in date sequences  
**Logic:** Use SQL `LAG()` window function to find date gaps > 1 day  
**Warning condition:** Any gaps found in lookback window (default: 30 days)  
**Output:** List of gaps with `{gap_start, gap_end, days_missing}` per ticker

**SQL Implementation:**
```sql
SELECT date, LAG(date) OVER (ORDER BY date) as prev_date
FROM price_metrics 
WHERE ticker = :ticker 
  AND date >= :start_date 
  AND date <= :end_date
ORDER BY date
```

### 3. Ticker Whitelist Validation
**Purpose:** Prevent unauthorized tickers from being processed  
**Logic:** Compare processed tickers against `TICKERS` Airflow Variable  
**Failure condition:** Any processed ticker not in allowed list  
**Fallback:** Reads from environment variable `TICKERS` if not in Airflow context

### Validation Results Structure

```json
{
  "status": "success|warning|failed",
  "validations": {
    "row_count": {
      "status": "success|failed",
      "details": {"AAPL": 1250, "MSFT": 1248}
    },
    "date_continuity": {
      "status": "success|warning",
      "details": {
        "AAPL": {
          "total_dates": 30,
          "gaps": [],
          "date_range": "2024-01-01 to 2024-01-30"
        }
      }
    },
    "ticker_whitelist": {
      "status": "success|failed",
      "details": {
        "allowed_tickers": ["AAPL", "MSFT", "NVDA"],
        "processed_tickers": ["AAPL", "MSFT"]
      }
    }
  },
  "errors": [],
  "warnings": []
}
```

### When to Use Each Validation Layer

| Layer | Use Case | Typical Issues Detected |
|-------|----------|------------------------|
| **Row Count** | Every run | Empty results, API failures, ticker delisting |
| **Date Continuity** | Production monitoring | Market holidays, API downtime, incremental processing bugs |
| **Ticker Whitelist** | Security/compliance | Unauthorized tickers, configuration drift |

All three DAGs leverage this validation framework after data loading completes.

---

## Appendix

### A. Environment Variable Reference

See [Prerequisites](#environment-variables) for full `.env.example` with descriptions. Key variables:

```bash
# Azure Resources
AZURE_SUBSCRIPTION_ID=12345678-90ab-cdef-1234-567890abcdef
AZURE_LOCATION=eastus
AZURE_RESOURCE_GROUP=rg-stock-pipeline
AZURE_ACR_NAME=acrstockpipeline

# Database
POSTGRES_USER=stockuser
POSTGRES_PASSWORD=SecureP@ss123!
POSTGRES_DB=stockdb

# Airflow
AIRFLOW_ADMIN_USERNAME=admin
AIRFLOW_ADMIN_PASSWORD=AdminPass789!
AIRFLOW_FERNET_KEY=<base64-32-byte-key>
AIRFLOW_SECRET_KEY=<random-32-char-string>

# ETL
TICKERS=AAPL,MSFT,NVDA
START_DATE=2019-01-01
INTERVAL=1d
```

### B. Deployment Script Reference

**`resource_setup.sh`:**
- Validates `.env` variables (subscription, location, RG, ACR name)
- Registers Azure resource providers
- Creates resource group (idempotent)
- Creates Basic SKU ACR with admin auth enabled
- Outputs ACR login server for image tagging

**`build_and_push.sh`:**
- Sources `.env` and retrieves ACR credentials
- Builds three Docker images:
  - `stock-pipeline-airflow:latest` – Airflow 2.9.3 + DAGs + ETL code
  - `stock-pipeline-etl:latest` – Python 3.11 + yfinance + pandas
  - `stock-pipeline-frontend:latest` – Streamlit + Plotly
- Pushes to ACR using `docker push`
- Reminds user to update `aci-stock-pipeline.yaml` if ACR name changed

**`deploy.sh`:**
- Sources `.env` and retrieves ACR credentials
- Runs `envsubst` to generate `aci-stock-pipeline-generated.yaml`
- Deploys container group via `az container create --file`
- Retrieves public IP and displays Airflow/Streamlit URLs

### C. Ports & Endpoints Matrix

| Component | Container Name | Port | Protocol | Exposure | Purpose |
|-----------|----------------|------|----------|----------|---------|
| Airflow Webserver | `airflow-webserver` | 8080 | HTTP | Public | DAG management UI (includes ETL code at `/opt/app`) |
| Streamlit Dashboard | `frontend` | 8501 | HTTP | Public | Data visualization |
| PostgreSQL | `db` | 5432 | TCP | Internal (localhost) | Database server |
| Airflow Scheduler | `airflow-scheduler` | – | – | Internal | Task orchestration (includes ETL code at `/opt/app`) |
| ETL Container | `etl` | – | – | Internal | Manual execution via `az container exec` (runs `tail -f /dev/null`) |

**Access:**
- Airflow: `http://<public-ip>:8080` (login with `AIRFLOW_ADMIN_*` credentials)
- Streamlit: `http://<public-ip>:8501` (no auth)
- Postgres: `psql -h localhost -U {{POSTGRES_USER}} -d {{POSTGRES_DB}}` (from within container group)

### D. Minimal Bicep Template (Alternative to Scripts)

For teams preferring IaC tools over bash scripts, here's a minimal Bicep template:

```bicep
param location string = resourceGroup().location
param acrName string
param containerGroupName string = 'stock-pipeline-group'

resource acr 'Microsoft.ContainerRegistry/registries@2023-01-01-preview' = {
  name: acrName
  location: location
  sku: {
    name: 'Basic'
  }
  properties: {
    adminUserEnabled: true
  }
}

resource containerGroup 'Microsoft.ContainerInstance/containerGroups@2023-05-01' = {
  name: containerGroupName
  location: location
  properties: {
    osType: 'Linux'
    ipAddress: {
      type: 'Public'
      ports: [
        { port: 8080, protocol: 'TCP' }
        { port: 8501, protocol: 'TCP' }
      ]
    }
    imageRegistryCredentials: [
      {
        server: acr.properties.loginServer
        username: acr.listCredentials().username
        password: acr.listCredentials().passwords[0].value
      }
    ]
    containers: [
      // Add container definitions from aci-stock-pipeline.yaml
    ]
  }
}

output acrLoginServer string = acr.properties.loginServer
output publicIp string = containerGroup.properties.ipAddress.ip
```

Deploy via:
```bash
az deployment group create \
  --resource-group "{{RG_NAME}}" \
  --template-file main.bicep \
  --parameters acrName=acrstockpipeline
```

### E. Shell Compatibility Notes

| Feature | Git Bash (Windows) | PowerShell | Linux/macOS |
|---------|-------------------|------------|-------------|
| **`source .env`** | ✅ | ❌ (use `Get-Content .env \| ForEach-Object { ... }`) | ✅ |
| **`envsubst`** | ✅ (via Git Bash) | ❌ (use `-Replace` operator) | ✅ |
| **Line endings** | Convert to LF (`dos2unix`) | CRLF default | LF default |
| **Path quoting** | Use `"$(pwd)"` | Use `(Get-Location).Path` | Use `$(pwd)` |

**PowerShell alternative for `envsubst`:**
```powershell
# Load .env
Get-Content .env | ForEach-Object {
    $name, $value = $_ -split '=', 2
    Set-Item -Path "env:$name" -Value $value
}

# Template substitution
(Get-Content azure/aci-stock-pipeline.yaml) -replace '\$\{(\w+)\}', { (Get-Item "env:$($_.Groups[1].Value)").Value } | Set-Content azure/aci-stock-pipeline-generated.yaml
```

---

## Further Resources

- [Root README](https://github.com/PhilNiPN/stock-pipeline.git) – Pipeline architecture, local development, testing
- [Azure Container Instances Docs](https://learn.microsoft.com/azure/container-instances/)
- [Azure Container Registry Docs](https://learn.microsoft.com/azure/container-registry/)
- [Airflow TaskFlow API](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/taskflow.html)
- [Streamlit Docs](https://docs.streamlit.io/)

---

