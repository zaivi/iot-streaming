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


def clickhouse_query(sql, **parameters):
    return compose(
        "exec", "-T", "clickhouse", "sh", "-ec",
        'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" "$@"',
        "sh", *(f"--param_{name}={value}" for name, value in parameters.items()),
        input=sql,
    ).splitlines()


def check_clickhouse(factory, base):
    sql = """
SELECT toUnixTimestamp(toStartOfInterval(event_time, INTERVAL 10 SECOND)) - {base:UInt32},
       count(), avg(value), min(value), max(value)
FROM iot.sensor_readings
WHERE factory_id = {factory:String} AND sensor_type = 'temperature'
  AND event_time >= toDateTime({base:UInt32}) AND event_time < toDateTime({base:UInt32} + 30)
GROUP BY 1 ORDER BY 1
"""
    expected = ["0\t4\t272.25\t20\t999", "10\t2\t60\t50\t70", "20\t1\t80\t80\t80"]
    deadline = time.monotonic() + 45
    while True:
        rows = clickhouse_query(sql, factory=factory, base=base)
        if rows == expected:
            print("ClickHouse: all seven raw readings retained, including the late value of 999")
            return
        if time.monotonic() >= deadline:
            raise AssertionError(f"Expected {expected} for {factory}, got {rows}")
        time.sleep(1)


def check_clickhouse_rejections(factory):
    malformed = f"not-json-{factory}"
    missing_value = f"missing-value-{factory}"
    compose(
        "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
        "--bootstrap-server", "kafka:29092", "--topic", "telemetry.raw",
        input=malformed + "\n" + json.dumps({"event_id": missing_value, "schema_version": 1}) + "\n",
    )
    sql = """
SELECT countIf(raw_message = {malformed:String}),
       countIf(event_id = {missing_value:String} AND validation_error = 'Missing or non-finite value')
FROM iot.rejected_readings
"""
    deadline = time.monotonic() + 30
    while True:
        rows = clickhouse_query(sql, malformed=malformed, missing_value=missing_value)
        if rows == ["1\t1"]:
            print("ClickHouse: malformed JSON and missing values captured in rejected_readings")
            return
        if time.monotonic() >= deadline:
            raise AssertionError(f"Expected both rejected records, got {rows}")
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


def analytics_sql(sql, factory=None, machine=None):
    # Grafana normally resolves dashboard variables in the browser before calling /api/ds/query.
    for name, selected in (("factory", factory), ("machine", machine)):
        variable_filter = "$__conditionalAll(" + name + "_id IN (${" + name + ":singlequote}), $" + name + ")"
        condition = f"{name}_id = '{selected}'" if selected else "1=1"
        sql = sql.replace(variable_filter, condition)
    return sql.replace("${sensor:singlequote}", "'temperature'")


def query_analytics(panels, start, end, factory=None, machine=None):
    queries = []
    for panel in panels:
        target = dict(panel["targets"][0], refId=str(panel["id"]), intervalMs=10000, maxDataPoints=300)
        target["rawSql"] = analytics_sql(target["rawSql"], factory, machine)
        queries.append(target)
    response = grafana_request("/api/ds/query", {
        "from": str(start * 1000), "to": str(end * 1000), "queries": queries,
    })
    results = response["results"]
    for panel in panels:
        result = results[str(panel["id"])]
        if result.get("status", 200) != 200 or result.get("error") or not result.get("frames"):
            raise AssertionError(f"ClickHouse panel {panel['title']} failed: {result}")
    return results


def check_grafana_analytics(factory, base):
    dashboard = grafana_request("/api/dashboards/uid/factory-analytics")["dashboard"]
    panels = dashboard["panels"]
    end = int(time.time()) + 1
    results = query_analytics(panels, base, end)
    rejection_frame = results["12"]["frames"][0]
    reasons = dict(zip(*rejection_frame["data"]["values"]))
    if not reasons.get("Missing or non-finite value") or not any(
        reason.startswith("Cannot parse input") and count > 0 for reason, count in reasons.items()
    ):
        raise AssertionError(f"Grafana rejection panel did not include both errors: {reasons}")

    # Filter to the fixture in order to verify the late reading appears in the dashboard.
    selected = [panel for panel in panels if panel["id"] in (1, 2, 5, 8, 11)]
    results = query_analytics(selected, base, base + 29, factory, "machine-01")

    readings = results["1"]["frames"][0]["data"]["values"][0]
    machines = results["2"]["frames"][0]["data"]["values"][0]
    if readings != [7] or machines != [1]:
        raise AssertionError(f"Expected 7 readings and 1 machine, got {readings} and {machines}")

    sensor_frame = results["8"]["frames"][0]
    sensor = dict(zip((field["name"] for field in sensor_frame["schema"]["fields"]),
                      sensor_frame["data"]["values"]))
    if sensor["samples"] != [7] or sensor["minimum"] != [20] or sensor["maximum"] != [999]:
        raise AssertionError(f"ClickHouse sensor statistics do not include the late reading: {sensor}")

    series = results["5"]["frames"][0]
    times = series["data"]["values"][0]
    average_index = next(i for i, field in enumerate(series["schema"]["fields"]) if field["name"] == "average")
    averages = dict(zip(times, series["data"]["values"][average_index]))
    if averages.get(base * 1000) != 272.25:
        raise AssertionError(f"Expected late-inclusive window average 272.25, got {averages}")

    print(f"Grafana: all {len(panels)} ClickHouse panels query successfully; filtered fixture includes the late reading")


def main():
    factory = f"fixture-{uuid4().hex[:12]}"
    print(f"Publishing the deterministic out-of-order and late fixture as {factory}", flush=True)
    base = int(compose("run", "--rm", "--no-deps", "-T", "sensor-simulator", "--fixture", factory))
    check_timescale(factory, base)
    check_grafana(factory, base)
    check_clickhouse(factory, base)
    check_clickhouse_rejections(factory)
    check_grafana_analytics(factory, base)


if __name__ == "__main__":
    main()
