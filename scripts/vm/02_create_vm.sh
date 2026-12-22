#!/usr/bin/env bash
# Create a VM reachable only through Identity-Aware Proxy SSH. MongoDB is never exposed. Billable.
source "$(dirname "$0")/_common.sh"
require_yes CONFIRM_COST "This creates a billable VM and disk."
gcloud services enable iap.googleapis.com --project="$PROJECT"
# A dedicated network: the default network's 0.0.0.0/0 SSH and RDP rules do not apply here.
gcloud compute networks create "$NETWORK" --project="$PROJECT" --subnet-mode=custom
gcloud compute networks subnets create "$NETWORK" --project="$PROJECT" --network="$NETWORK" \
  --region="$REGION" --range=10.10.0.0/28
gcloud compute firewall-rules create "$NETWORK-iap-ssh" --project="$PROJECT" --network="$NETWORK" \
  --direction=INGRESS --allow=tcp:22 --source-ranges=35.235.240.0/20
# Read-only access to the raw bucket and nothing else.
gcloud iam service-accounts create "$VM-sa" --project="$PROJECT" --display-name="Glamira MongoDB VM"
# A new service account can take up to a minute to become visible to other services.
for attempt in $(seq 12); do
  if gcloud storage buckets add-iam-policy-binding "gs://$RAW_BUCKET" \
    --member="serviceAccount:$VM_SA" --role=roles/storage.objectViewer >/dev/null; then break; fi
  if [[ "$attempt" == 12 ]]; then echo "Could not grant bucket access; VM not created." >&2; exit 1; fi
  sleep 5
done
gcloud compute instances create "$VM" --project="$PROJECT" --zone="$ZONE" \
  --machine-type="${MACHINE_TYPE:-e2-standard-2}" --subnet="$NETWORK" \
  --image-family=debian-12 --image-project=debian-cloud \
  --boot-disk-size="${DISK_GB:-100}GB" --boot-disk-type=pd-balanced \
  --service-account="$VM_SA" --scopes=storage-ro \
  --shielded-secure-boot --metadata=enable-oslogin=TRUE,block-project-ssh-keys=TRUE \
  --max-run-duration="${MAX_RUN:-12h}" --instance-termination-action=STOP
echo "Connect with: gcloud compute ssh $VM --project=$PROJECT --zone=$ZONE --tunnel-through-iap"
