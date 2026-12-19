# Serving

`dashboards/factory-telemetry.json` plots average machine temperature and reading counts over 10-second windows. Compose provisions it with the TimescaleDB data source UID `timescaledb`. Open the [Factory Telemetry dashboard](http://127.0.0.1:3000/d/factory-telemetry/factory-telemetry) after starting the pipeline.

`analytics/telemetry.sql` contains ClickHouse queries for factory comparison, machine condition, sensor drill-down, power estimation, and stream quality. Run them with `make analytics`. See the [analytics guide](../docs/analytics.md).

`dashboards/factory-analytics.json` visualizes these analyses in the [Factory Analytics dashboard](http://127.0.0.1:3000/d/factory-analytics/factory-analytics) using the provisioned ClickHouse data source UID `clickhouse`. Use the factory, machine, drill-down sensor and time-range selectors. The default time range is one hour with a 30-second refresh.
