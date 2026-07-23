#!/bin/bash
# Example: deploy to Google Cloud Run, pulling config from Secret Manager.
# Replace the placeholders with your own project / region / instance names.
PROJECT_ID="YOUR_PROJECT_ID"
REGION="your-region"                       # e.g. europe-north1
SERVICE="polycop"
IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/polycop/app"
CLOUDSQL="${PROJECT_ID}:your-sql-region:your-db-instance"

gcloud run services update "$SERVICE" \
  --region="$REGION" \
  --project="$PROJECT_ID" \
  --image="$IMAGE" \
  --add-cloudsql-instances="$CLOUDSQL" \
  --no-cpu-throttling \
  --update-secrets=ADMIN_USER=ADMIN_USER:latest,ADMIN_PASS=ADMIN_PASS:latest,PRIVATE_KEY=PRIVATE_KEY:latest,COPY_AMOUNT=COPY_AMOUNT:latest,MIN_WIN_RATE=MIN_WIN_RATE:latest,MIN_TRADES=MIN_TRADES:latest,MAX_PRICE=MAX_PRICE:latest,MIN_EDGE=MIN_EDGE:latest,MAX_SIGNAL_AGE=MAX_SIGNAL_AGE:latest,POLL_INTERVAL=POLL_INTERVAL:latest,STOP_LOSS=STOP_LOSS:latest,TAKE_PROFIT=TAKE_PROFIT:latest,DAILY_SPEND_LIMIT=DAILY_SPEND_LIMIT:latest,TELEGRAM_TOKEN=TELEGRAM_TOKEN:latest,TELEGRAM_CHAT_ID=TELEGRAM_CHAT_ID:latest,DATABASE_URL=DATABASE_URL:latest,SECRET_KEY=SECRET_KEY:latest
