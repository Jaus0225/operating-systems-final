#!/usr/bin/env bash
set -euo pipefail
mkdir -p certs logs data
chmod 700 logs data
openssl req -x509 -newkey rsa:2048 -sha256 -days 30 -nodes -keyout certs/server.key -out certs/server.crt -subj '/CN=localhost'
chmod 600 certs/server.key
