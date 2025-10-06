#!/usr/bin/env bash
set -euo pipefail

# --- Load .env ---
if [[ ! -f .env ]]; then
  echo "Error: .env file not found. Copy env.example to .env and configure it." >&2
  exit 1
fi
set -a; source .env; set +a

# --- Required vars ---
: "${AZURE_SUBSCRIPTION_ID?Error: AZURE_SUBSCRIPTION_ID not set in .env}"
: "${AZURE_LOCATION?Error: AZURE_LOCATION not set in .env}"
: "${AZURE_RESOURCE_GROUP?Error: AZURE_RESOURCE_GROUP not set in .env}"
: "${AZURE_ACR_NAME?Error: AZURE_ACR_NAME not set in .env}"

# --- Basic validation ---
if [[ ! "$AZURE_ACR_NAME" =~ ^[a-z0-9]{5,50}$ ]]; then
  echo "Error: AZURE_ACR_NAME must match ^[a-z0-9]{5,50}\$ (lowercase letters/numbers only)." >&2
  exit 1
fi

# --- Ensure login & subscription ---
az account show >/dev/null 2>&1 || az login --use-device-code
az account set --subscription "$AZURE_SUBSCRIPTION_ID"
echo " Subscription set: $(az account show --query '{name:name,id:id}' -o tsv)"

# --- Provider registration (defensive, usually fast if already registered) ---
az provider register --namespace Microsoft.ContainerRegistry --wait >/dev/null
az provider register --namespace Microsoft.Resources --wait >/dev/null

# --- Resource Group ---
if az group show --name "$AZURE_RESOURCE_GROUP" >/dev/null 2>&1; then
  echo " Resource group '$AZURE_RESOURCE_GROUP' exists"
else
  az group create --name "$AZURE_RESOURCE_GROUP" --location "$AZURE_LOCATION" --output none
  echo "Resource group '$AZURE_RESOURCE_GROUP' created in $AZURE_LOCATION"
fi

# --- ACR: create if missing ---
set +e
az acr show --name "$AZURE_ACR_NAME" --resource-group "$AZURE_RESOURCE_GROUP" >/dev/null 2>&1
acr_exists=$?
set -e

if [[ $acr_exists -ne 0 ]]; then
  # Check global name availability to avoid opaque errors
  name_available=$(az acr check-name --name "$AZURE_ACR_NAME" --query nameAvailable -o tsv)
  if [[ "$name_available" != "true" ]]; then
    reason=$(az acr check-name --name "$AZURE_ACR_NAME" --query reason -o tsv)
    message=$(az acr check-name --name "$AZURE_ACR_NAME" --query message -o tsv || true)
    echo "Error: ACR name '$AZURE_ACR_NAME' is not available. Reason: $reason ${message:+($message)}" >&2
    echo "Choose a different AZURE_ACR_NAME (globally unique)." >&2
    exit 1
  fi

  echo " Creating ACR '$AZURE_ACR_NAME' (Basic SKU)…"
  az acr create \
    --name "$AZURE_ACR_NAME" \
    --resource-group "$AZURE_RESOURCE_GROUP" \
    --location "$AZURE_LOCATION" \
    --sku Basic \
    --admin-enabled true \
    --only-show-errors \
    --output none
  echo " ACR '$AZURE_ACR_NAME' created"
else
  echo " ACR '$AZURE_ACR_NAME' already exists in RG '$AZURE_RESOURCE_GROUP'"
fi

# --- Output login server ---
ACR_LOGIN_SERVER=$(az acr show --name "$AZURE_ACR_NAME" --resource-group "$AZURE_RESOURCE_GROUP" --query loginServer -o tsv)
echo ""
echo "Azure resources ready:"
echo "  Resource Group : $AZURE_RESOURCE_GROUP"
echo "  Location       : $AZURE_LOCATION"
echo "  Container Reg. : $AZURE_ACR_NAME"
echo "  Login Server   : $ACR_LOGIN_SERVER"