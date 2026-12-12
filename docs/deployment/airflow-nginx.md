# Apache Airflow & `airflow.netruners.ir` Deployment Guide (`#54`)

## 1. Docker Compose Stack (`--profile airflow`)
`docker-compose.yml` defines an isolated Airflow stack on `noc_net` under `profiles: ["airflow"]`:
- `airflow-postgres` (`postgres:16-alpine`, `256m` RAM)
- `airflow-init` (runs `airflow db migrate` and creates the initial admin user)
- `airflow-webserver` (`127.0.0.1:8080:8080`, `768m` RAM)
- `airflow-scheduler` (`LocalExecutor`, `768m` RAM)

Mandatory reverse-proxy & hardening settings are preconfigured:
- `AIRFLOW__CORE__EXECUTOR=LocalExecutor`
- `AIRFLOW__CORE__LOAD_EXAMPLES=False`
- `AIRFLOW__WEBSERVER__BASE_URL=https://airflow.netruners.ir`
- `AIRFLOW__WEBSERVER__ENABLE_PROXY_FIX=True`

Before starting Airflow, generate strong secrets in `.env`:
```bash
python3 -c "import secrets; print('AIRFLOW_POSTGRES_PASSWORD=' + secrets.token_hex(24)); print('AIRFLOW_ADMIN_PASSWORD=' + secrets.token_hex(16)); print('AIRFLOW_SECRET_KEY=' + secrets.token_hex(32))"
```
Then start via:
```bash
make up-airflow
```

## 2. Production Subdomain (`https://airflow.netruners.ir`)
1. **DNS:** Add an `A` record for `airflow.netruners.ir` pointing to the VPS public IP (**DNS only / grey cloud** so Certbot HTTP-01 works directly).
2. **Enable Nginx site & issue SSL certificate:**
   ```bash
   sudo cp 05_api_grafana/nginx/airflow.netruners.ir.conf /etc/nginx/sites-available/airflow.netruners.ir
   sudo ln -sf /etc/nginx/sites-available/airflow.netruners.ir /etc/nginx/sites-enabled/airflow.netruners.ir
   sudo nginx -t && sudo systemctl reload nginx
   sudo certbot --nginx -d airflow.netruners.ir
   ```
3. **Verify:** Open `https://airflow.netruners.ir`, sign in with `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`, and trigger `cdr_batch_reconcile_pipeline` with config `{"dataset": "dev", "run_id": "airflow-dev-01"}`.
