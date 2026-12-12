# Prometheus Monitoring & `prom.netruners.ir` Deployment Guide (`#53`)

## 1. Local / Docker Compose Stack
`docker-compose.yml` runs three lightweight observability services on `noc_net`:
- `prometheus` (`prom/prometheus:v2.55.1`, bound to `127.0.0.1:9090`, `--storage.tsdb.retention.time=7d`)
- `node-exporter` (`prom/node-exporter:v1.8.2`) for host CPU, RAM, disk, and network metrics
- `cadvisor` (`gcr.io/cadvisor/cadvisor:v0.49.1`) for per-container (`cdr-*`) CPU and memory metrics

Scrape targets are configured in [05_api_grafana/prometheus/prometheus.yml](../../05_api_grafana/prometheus/prometheus.yml), including FastAPI's `/metrics` endpoint (`api:8000/metrics`).
Grafana automatically provisions the `Prometheus-NOC` datasource ([prometheus.yml](../../05_api_grafana/grafana/provisioning/datasources/prometheus.yml)) and the `Infrastructure & API Monitoring — Prometheus` dashboard ([infra-monitoring.json](../../05_api_grafana/grafana/dashboards/infra-monitoring.json)).

## 2. Production Subdomain (`https://prom.netruners.ir`)
1. **DNS:** Add an `A` record for `prom.netruners.ir` pointing to the VPS public IP (**DNS only / grey cloud** if using Cloudflare, so Certbot HTTP-01 works directly).
2. **Create `htpasswd` credentials:**
   ```bash
   sudo apt-get update && sudo apt-get install -y apache2-utils
   sudo htpasswd -c /etc/nginx/.htpasswd-prom promadmin
   ```
3. **Enable Nginx site & issue SSL certificate:**
   ```bash
   sudo cp 05_api_grafana/nginx/prom.netruners.ir.conf /etc/nginx/sites-available/prom.netruners.ir
   sudo ln -sf /etc/nginx/sites-available/prom.netruners.ir /etc/nginx/sites-enabled/prom.netruners.ir
   sudo nginx -t && sudo systemctl reload nginx
   sudo certbot --nginx -d prom.netruners.ir
   ```
4. **Verify:** Open `https://prom.netruners.ir/targets` — Basic Auth prompt appears, TLS is valid, and all 4 targets (`prometheus`, `node-exporter`, `cadvisor`, `fastapi-noc-api`) show `UP`.
