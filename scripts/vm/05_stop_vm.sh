#!/usr/bin/env bash
# Stop the VM: compute and external IP charges end, disk charges continue until the VM is deleted.
source "$(dirname "$0")/_common.sh"
gcloud compute instances stop "$VM" --project="$PROJECT" --zone="$ZONE"
gcloud compute instances describe "$VM" --project="$PROJECT" --zone="$ZONE" --format='value(status)'
echo "To end disk charges, delete the VM and its data after saving your evidence:"
echo "  gcloud compute instances delete $VM --project=$PROJECT --zone=$ZONE"
