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

# Required variables
: "${AZURE_RESOURCE_GROUP?Error: AZURE_RESOURCE_GROUP not set in .env}"
: "${AZURE_ACR_NAME?Error: AZURE_ACR_NAME not set in .env}"

# Get ACR credentials and export for envsubst
export ACR_LOGIN_SERVER=$(az acr show --name "$AZURE_ACR_NAME" --query loginServer -o tsv)
export ACR_USERNAME=$(az acr credential show --name "$AZURE_ACR_NAME" --query username -o tsv)
export ACR_PASSWORD=$(az acr credential show --name "$AZURE_ACR_NAME" --query passwords[0].value -o tsv)

# Set defaults
export END_DATE="${END_DATE:-}"

# Generating deployment YAML 
envsubst < azure/aci-stock-pipeline.yaml > azure/aci-stock-pipeline-generated.yaml
echo " Generated azure/aci-stock-pipeline-generated.yaml"

# Deploying container group to Azure
az container create \
  --resource-group "$AZURE_RESOURCE_GROUP" \
  --file azure/aci-stock-pipeline-generated.yaml

# Retrieving public IP 
PUBLIC_IP=$(az container show \
  --resource-group "$AZURE_RESOURCE_GROUP" \
  --name stock-pipeline-group \
  --query ipAddress.ip -o tsv)


echo "Deployment Complete!"
echo "Airflow UI: http://$PUBLIC_IP:8080"
echo "Streamlit Dashboard: http://$PUBLIC_IP:8501"
echo ""
echo "Airflow Credentials:"
echo "  Username: $AIRFLOW_ADMIN_USERNAME"
echo "  Password: $AIRFLOW_ADMIN_PASSWORD"

