# FastAPI (`api.netruners.ir`) & Unified Subdomain Nginx/SSL Guide (`#56`)

## 1. Subdomain Architecture Summary
All backend services bind strictly to `127.0.0.1` in [docker-compose.yml](../../docker-compose.yml). Only ports `22`, `80`, and `443` are exposed through `ufw`, and Nginx terminates TLS via Let's Encrypt Certbot.

| Subdomain | Upstream (Loopback) | Auth / Hardening | Nginx Config |
|---|---|---|---|
| `https://noc.netruners.ir` | `127.0.0.1:3000` (Grafana) | Grafana RBAC (`admin` + `noc-viewer`), WebSocket `/api/live/` | [noc.netruners.ir.conf](../../05_api_grafana/nginx/noc.netruners.ir.conf) |
| `https://api.netruners.ir` | `127.0.0.1:8000` (FastAPI) | Read-only ClickHouse (`grafana_reader`), `/metrics` blocked (`403`) | [api.netruners.ir.conf](../../05_api_grafana/nginx/api.netruners.ir.conf) |
| `https://prom.netruners.ir` | `127.0.0.1:9090` (Prometheus) | Nginx Basic Auth (`/etc/nginx/.htpasswd-prom`) | [prom.netruners.ir.conf](../../05_api_grafana/nginx/prom.netruners.ir.conf) |
| `https://airflow.netruners.ir` | `127.0.0.1:8080` (Airflow) | Airflow Auth + `ENABLE_PROXY_FIX=True` | [airflow.netruners.ir.conf](../../05_api_grafana/nginx/airflow.netruners.ir.conf) |

## 2. DNS Configuration
In your DNS provider, create `A` records pointing to the production VPS IP (**DNS only / grey cloud** so Certbot HTTP-01 succeeds):
- `noc.netruners.ir` -> `<VPS_IP>`
- `api.netruners.ir` -> `<VPS_IP>`
- `prom.netruners.ir` -> `<VPS_IP>`
- `airflow.netruners.ir` -> `<VPS_IP>`

## 3. One-Shot Nginx & Certbot Setup on Ubuntu VPS
Run from `/opt/telecom-cdr-noc` on the production server:

```bash
# 1. Create Basic Auth credentials for Prometheus (prom.netruners.ir)
sudo apt-get update && sudo apt-get install -y apache2-utils
sudo htpasswd -c /etc/nginx/.htpasswd-prom promadmin

# 2. Install and enable all 4 Nginx site configs
for site in noc.netruners.ir api.netruners.ir prom.netruners.ir airflow.netruners.ir; do
  sudo cp "05_api_grafana/nginx/${site}.conf" "/etc/nginx/sites-available/${site}"
  sudo ln -sf "/etc/nginx/sites-available/${site}" "/etc/nginx/sites-enabled/${site}"
done

# 3. Validate and reload Nginx
sudo nginx -t && sudo systemctl reload nginx

# 4. Issue / renew Let's Encrypt TLS certificates for all subdomains
sudo certbot --nginx -d noc.netruners.ir -d api.netruners.ir -d prom.netruners.ir -d airflow.netruners.ir
```

## 4. Verification Checklist (Post-Deploy)
```bash
# FastAPI health and Swagger UI (expect HTTP 200)
curl -fsS https://api.netruners.ir/health
curl -fsS -o /dev/null -w "%{http_code}\n" https://api.netruners.ir/docs

# Public /metrics must be blocked (expect HTTP 403)
curl -s -o /dev/null -w "%{http_code}\n" https://api.netruners.ir/metrics

# Firewall check: ensure internal ports (3000, 8000, 8080, 8123, 9090, 9092) are NOT open publicly
sudo ufw status verbose
ss -tlnp | grep -E ':(3000|8000|8080|8123|9090|9092)\b'
```
