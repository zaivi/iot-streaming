# Serving

Keep exported Grafana dashboards in `dashboards/` once TimescaleDB contains windowed results. The provisioned TimescaleDB data source has UID `timescaledb`, which dashboards can reference across installations. A future query API can live in `api/`.
