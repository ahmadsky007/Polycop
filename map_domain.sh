#!/bin/bash
# Example: map a custom domain to the Cloud Run service.
gcloud beta run domain-mappings create \
  --service=polycop \
  --domain=your-domain.com \
  --region=your-region \
  --project=YOUR_PROJECT_ID
