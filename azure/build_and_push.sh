#!/usr/bin/env bash
set -euo pipefail

# Load environment variables from .env
if [[ ! -f .env ]]; then
  echo "Error: .env file not found. Copy env.example to .env and configure it."
  exit 1
fi

set -a
source .env
set +a

: "${AZURE_ACR_NAME?Error: AZURE_ACR_NAME not set in .env}"

# Retrieving ACR login server
ACR_LOGIN_SERVER=$(az acr show --name "$AZURE_ACR_NAME" --query loginServer --output tsv)
if [[ -z "$ACR_LOGIN_SERVER" ]]; then
  echo "Error: Failed to determine ACR login server. Ensure the registry exists." >&2
  exit 1
fi

echo "Using registry: $ACR_LOGIN_SERVER"

# Get ACR credentials dynamically
export ACR_USERNAME=$(az acr credential show --name "$AZURE_ACR_NAME" --query username -o tsv)
export ACR_PASSWORD=$(az acr credential show --name "$AZURE_ACR_NAME" --query passwords[0].value -o tsv)

# Logging in to Azure Container Registry
az acr login --name "$AZURE_ACR_NAME"

# Build the custom Airflow image.
docker build -t "$ACR_LOGIN_SERVER/stock-pipeline-airflow:latest" -f Dockerfile.airflow .

# Build the ETL image.
docker build -t "$ACR_LOGIN_SERVER/stock-pipeline-etl:latest" -f Dockerfile.app .

# Build the frontend image.
docker build -t "$ACR_LOGIN_SERVER/stock-pipeline-frontend:latest" -f Dockerfile.frontend .

echo "Pushing images to $ACR_LOGIN_SERVER"
docker push "$ACR_LOGIN_SERVER/stock-pipeline-airflow:latest"
docker push "$ACR_LOGIN_SERVER/stock-pipeline-etl:latest"
docker push "$ACR_LOGIN_SERVER/stock-pipeline-frontend:latest"

echo "Finished building and pushing images.  Update azure/aci-stock-pipeline.yaml with ACR_LOGIN_SERVER=$ACR_LOGIN_SERVER and redeploy."