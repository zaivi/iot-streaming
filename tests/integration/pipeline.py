import json
import subprocess
import time
from uuid import uuid4


def compose(*args, input=None):
    return subprocess.run(
        ["docker", "compose", *args], input=input, stdout=subprocess.PIPE, text=True,
        check=True, timeout=90,
    ).stdout


def check_timescale(factory, base):
    sql = """
SELECT extract(epoch FROM (window_start - to_timestamp(:base)))::int,
       extract(epoch FROM (window_end - window_start))::int,
       sample_count, avg_value, min_value, max_value
FROM telemetry.sensor_windows
WHERE factory_id = :'factory' AND machine_id = 'machine-01'
  AND sensor_type = 'temperature' AND unit = 'celsius'
  AND window_start >= to_timestamp(:base) AND window_start < to_timestamp(:base + 20)
ORDER BY window_start;
"""
    expected = ["0|10|3|30|20|40", "10|10|2|60|50|70"]
    deadline = time.monotonic() + 30
    while True:
        rows = compose(
            "exec", "-T", "timescaledb", "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-U", "iot_admin", "-d", "iot",
            "-v", f"factory={factory}", "-v", f"base={base}", input=sql,
        ).splitlines()
        if rows == expected:
            print("TimescaleDB: window counts 3 and 2, averages 30 and 60, and correct min/max")
            return
        if time.monotonic() >= deadline:
            raise AssertionError(f"Expected {expected} for {factory}, got {rows}")
        time.sleep(1)


def grafana_request(path, body=None):
    # The Grafana admin credential stays in its container.
    script = """
auth=$(printf 'admin:%s' "$GF_SECURITY_ADMIN_PASSWORD" | base64 | tr -d '\\n')
url="http://127.0.0.1:3000$1"
if [ "$#" -eq 2 ]; then
    wget -qO- --header="Authorization: Basic $auth" --header='Content-Type: application/json' --post-data="$(cat)" "$url"
else
    wget -qO- --header="Authorization: Basic $auth" "$url"
fi
"""
    args = ["exec", "-T", "grafana", "sh", "-ec", script, "sh", path]
    if body is not None:
        args.append("post")
    return json.loads(compose(*args, input=json.dumps(body) if body is not None else None))


def check_grafana(factory, base):
    dashboard = grafana_request("/api/dashboards/uid/factory-telemetry")["dashboard"]
    queries = [dict(panel["targets"][0], refId=str(panel["id"])) for panel in dashboard["panels"]]
    response = grafana_request("/api/ds/query", {
        "from": str(base * 1000), "to": str((base + 19) * 1000), "queries": queries,
    })
    for query in queries:
        result = response["results"][query["refId"]]
        if result.get("status", 200) != 200 or not result.get("frames"):
            raise AssertionError(f"Grafana dashboard query failed: {result}")

    series = f"{factory}/machine-01"
    observed = {}
    for frame in response["results"]["1"]["frames"]:
        fields = frame["schema"]["fields"]
        values = frame["data"]["values"]
        times = next(values[i] for i, field in enumerate(fields) if field["type"] == "time")
        for i, field in enumerate(fields):
            if field["name"] == series or series in field.get("labels", {}).values():
                observed.update(zip(times, values[i]))
    expected = {base * 1000: 30, (base + 10) * 1000: 60}
    if observed != expected:
        raise AssertionError(f"Grafana expected fixture series {expected}, got {observed}")
    print("Grafana: both provisioned panels query TimescaleDB and the temperature series matches the fixture")


def main():
    factory = f"fixture-{uuid4().hex[:12]}"
    print(f"Publishing the deterministic out-of-order and late fixture as {factory}", flush=True)
    base = int(compose("run", "--rm", "--no-deps", "-T", "sensor-simulator", "--fixture", factory))
    check_timescale(factory, base)
    check_grafana(factory, base)


if __name__ == "__main__":
    main()
