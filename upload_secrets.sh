#!/bin/bash
PROJECT=YOUR_PROJECT_ID
ENV_FILE=".env"

while IFS='=' read -r key value; do
  [[ -z "$key" || "$key" == \#* ]] && continue
  echo -n "$value" | gcloud secrets create "$key" --data-file=- --project=$PROJECT 2>/dev/null
  if [ $? -eq 0 ]; then
    echo "Created: $key"
  else
    echo "Skipped (already exists): $key"
  fi
done < "$ENV_FILE"
