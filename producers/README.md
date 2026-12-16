# Producers

The simulator in `sensor_simulator/` publishes five kinds of readings per machine to `telemetry.raw`. The default run uses a seeded noise generator and records UTC event and ingestion times. Kafka delivery failures exit the process and appear in the service logs.

After starting the pipeline, pause the default simulator and run a smaller foreground workload with a different seed.

```sh
docker compose --profile pipeline stop sensor-simulator
docker compose run --rm --no-deps sensor-simulator --factories 1 --machines 2 --interval 2 --seed 7
```

`make pipeline` resumes the default simulator. `make test-pipeline` publishes a separate, deterministic fixture with a unique factory ID.
