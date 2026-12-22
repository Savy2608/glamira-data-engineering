#!/usr/bin/env bash
# Run ON THE VM (Debian 12). Installs MongoDB 8.0 with authentication, listening on localhost only.
set -euo pipefail
CRED="$HOME/.glamira_mongo.env"
if [[ -e "$CRED" ]]; then echo "$CRED exists; MongoDB is already configured." >&2; exit 1; fi
sudo apt-get update -q
sudo apt-get install -yq gnupg curl openssl python3-venv git
curl -fsSL https://pgp.mongodb.com/server-8.0.asc |
  sudo gpg --yes --dearmor -o /usr/share/keyrings/mongodb-server-8.0.gpg
echo "deb [ signed-by=/usr/share/keyrings/mongodb-server-8.0.gpg ] https://repo.mongodb.org/apt/debian bookworm/mongodb-org/8.0 main" |
  sudo tee /etc/apt/sources.list.d/mongodb-org-8.0.list >/dev/null
sudo apt-get update -q
sudo apt-get install -yq mongodb-org

write_config() { # authorization state
  sudo tee /etc/mongod.conf >/dev/null <<CONF
storage:
  dbPath: /var/lib/mongodb
systemLog:
  destination: file
  logAppend: true
  path: /var/log/mongodb/mongod.log
net:
  port: 27017
  bindIp: 127.0.0.1
security:
  authorization: $1
CONF
}
wait_ready() {
  for _ in $(seq 30); do
    if mongosh --quiet --eval 'db.runCommand({ping: 1}).ok' >/dev/null 2>&1; then return; fi
    sleep 1
  done
  echo "MongoDB did not start; see /var/log/mongodb/mongod.log" >&2; exit 1
}
# Authentication is on from the first start; the localhost exception allows creating the first user only.
write_config enabled
sudo systemctl enable --now mongod
wait_ready
ADMIN_PW="$(openssl rand -hex 24)"; APP_PW="$(openssl rand -hex 24)"
export ADMIN_PW APP_PW
mongosh --quiet admin --eval '
  db.createUser({user: "admin", pwd: process.env.ADMIN_PW, roles: ["userAdminAnyDatabase"]});
  db.auth("admin", process.env.ADMIN_PW);
  db.createUser({user: "glamira", pwd: process.env.APP_PW, roles: [{role: "readWrite", db: "countly"}]});' >/dev/null
umask 077
printf 'export MONGO_ADMIN_URI="mongodb://admin:%s@127.0.0.1/admin"\nexport MONGO_URI="mongodb://glamira:%s@127.0.0.1/countly?authSource=admin"\n' \
  "$ADMIN_PW" "$APP_PW" > "$CRED"

# shellcheck disable=SC1090
source "$CRED"
mongosh "$MONGO_URI" --quiet --eval 'print("authenticated:", db.runCommand({ping: 1}).ok)'
if mongosh --quiet countly --eval 'db.summary.findOne()' >/dev/null 2>&1; then
  echo "Unauthenticated read succeeded; do not load data." >&2; exit 1
fi
LISTEN="$(sudo ss -ltnH 'sport = :27017' | awk '{print $4}' | sort -u)"
if [[ "$LISTEN" != "127.0.0.1:27017" ]]; then
  echo "MongoDB is listening beyond localhost." >&2; exit 1
fi
echo "MongoDB ready on 127.0.0.1 only. Credentials are in $CRED (mode 600)."
