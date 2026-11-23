"""AZ별 NAT 장애를 재확인하고 기본 경로를 전환하는 Controller."""

import hmac
from ipaddress import ip_address, ip_network
import json
import logging
import os
import re
import ssl
import sys
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Lock, Thread
from time import gmtime, time
from urllib.parse import urlencode
from urllib.request import Request, urlopen

MAX_BODY_BYTES = 128 * 1024
DEFAULT_ROUTE = "0.0.0.0/0"
FRESH_SECONDS = 45
STABLE_SECONDS = 120
SWITCH_TIMEOUT = 90
REBOOT_GRACE_SECONDS = 60
PROMETHEUS = "http://prometheus-operated.monitoring.svc.cluster.local:9090"
STATE_NAME = "nat-controller-state"


def read_json(url, *, data=None, method="GET", headers=None, context=None):
    request = Request(url, data=data, method=method, headers=headers or {})
    with urlopen(request, timeout=3, context=context) as response:
        return json.load(response)


# 각 목적지의 값과 실제 수집 시각을 함께 확인
class ProbeResults:
    def check(self, az, targets, job, *, after, healthy):
        if not targets:
            return None
        labels = (
            f'job={json.dumps(job)}, namespace="monitoring", '
            f'service="blackbox-exporter", az={json.dumps(az)}'
        )
        probe = f"probe_success{{{labels}}}"
        up = f"up{{{labels}}}"
        # 성공·실패를 모두 읽어 중복 대상에 상반된 결과가 있어도 조치를 차단한다.
        queries = [
            f'label_replace(timestamp(({probe} == {value}) and ({up} == 1)), '
            f'"probe_ok", "{value}", "job", ".+")'
            for value in (0, 1)
        ]
        query = urlencode({"query": " or ".join(queries)})
        response = read_json(f"{PROMETHEUS}/api/v1/query?{query}")
        if response.get("status") != "success" or response["data"]["resultType"] != "vector":
            raise RuntimeError("Invalid Prometheus response")
        now = time()
        observed = {}
        expected = "1" if healthy else "0"
        for sample in response["data"]["result"]:
            labels = sample["metric"]
            target = labels.get("instance")
            if target not in targets:
                continue
            collected = float(sample["value"][1])
            if not max(after, now - FRESH_SECONDS) < collected <= now + 5 or labels["probe_ok"] != expected:
                return None
            observed[target] = min(collected, observed.get(target, collected))
        return min(observed.values()) if set(observed) == set(targets) else None


# Pod가 교체돼도 같은 장애에 재부팅을 다시 요청하지 않도록 이력을 보관
class RecoveryState:
    def __init__(self):
        account = Path("/var/run/secrets/kubernetes.io/serviceaccount")
        self.token = account / "token"
        namespace = account.joinpath("namespace").read_text().strip()
        self.context = ssl.create_default_context(cafile=str(account / "ca.crt"))
        self.url = f"https://kubernetes.default.svc/api/v1/namespaces/{namespace}/configmaps/{STATE_NAME}"

    def request(self, **kwargs):
        headers = {"Authorization": "Bearer " + self.token.read_text().strip(), "Content-Type": "application/json"}
        return read_json(self.url, headers=headers, context=self.context, **kwargs)

    def load(self):
        resource = self.request()
        return json.loads(resource.get("data", {}).get("incidents", "{}")), resource

    def save(self, incidents, resource):
        resource["data"] = {"incidents": json.dumps(incidents)}
        # API 서버가 resourceVersion이 오래된 갱신을 거절한다.
        return self.request(data=json.dumps(resource).encode(), method="PUT")


# 잘못된 대상이나 다른 AZ의 ID가 설정에 섞이지 않도록 검사
def validate_config(config):
    if not isinstance(config, dict):
        raise ValueError("Controller config must be an object")
    region = config.get("region")
    if not isinstance(region, str) or not re.fullmatch(r"[a-z]{2}(?:-[a-z]+)+-\d+", region):
        raise ValueError("Invalid AWS region")
    if not re.fullmatch(r"vpc-(?:[0-9a-f]{8}|[0-9a-f]{17})", str(config.get("vpc_id", ""))):
        raise ValueError("Invalid VPC ID")
    targets = config.get("targets")
    if not isinstance(targets, dict) or len(targets) < 2:
        raise ValueError("At least two AZ targets are required")
    for az, target in targets.items():
        if not isinstance(az, str) or not az.startswith(region) or not isinstance(target, dict):
            raise ValueError("Invalid AZ target")
        for field, prefix in (("instance_id", "i"), ("network_interface_id", "eni"), ("route_table_id", "rtb")):
            value = target.get(field)
            if not isinstance(value, str) or not re.fullmatch(prefix + r"-(?:[0-9a-f]{8}|[0-9a-f]{17})", value):
                raise ValueError("Invalid target field: " + field)
        failover_az = target.get("failover_az")
        if not isinstance(failover_az, str) or failover_az == az or failover_az not in targets:
            raise ValueError("Invalid failover AZ")
    for field in ("instance_id", "network_interface_id", "route_table_id"):
        if len({target[field] for target in targets.values()}) != len(targets):
            raise ValueError("AZ targets must have distinct " + field)
    for key in ("probe_targets", "recovery_probe_targets"):
        destinations = config.get(key, [])
        if not isinstance(destinations, list) or (key == "probe_targets" and not destinations):
            raise ValueError("Missing " + key)
        for destination in destinations:
            address, port = destination.split(":")
            ip = ip_address(address)
            if ip.version != 4 or not ip.is_global or not port.isdecimal() or not 1 <= int(port) <= 65535:
                raise ValueError("Invalid TCP probe target")
    if (
        {item.split(":")[0] for item in config["probe_targets"]}
        & {item.split(":")[0] for item in config.get("recovery_probe_targets", [])}
    ):
        raise ValueError("Recovery and service probe IPs must differ")
    return config


class Controller:
    def __init__(self, config, ec2, writes, probes, state):
        self.config = validate_config(config)
        self.targets = config["targets"]
        self.probe_targets = config["probe_targets"]
        self.recovery_targets = config.get("recovery_probe_targets", [])
        self.ec2 = ec2
        self.writes = writes
        self.probes = probes
        self.state = state
        self.lock = Lock()
        self.recovery_since = {}

    # 알람의 AWS 리소스 ID를 신뢰하지 않고 설정의 AZ에만 작업을 등록
    def process(self, payload):
        if not isinstance(payload, dict) or not isinstance(payload.get("alerts"), list) or not payload["alerts"]:
            raise ValueError("A non-empty alerts list is required")
        zones = {}
        ignored = 0
        for alert in payload["alerts"]:
            if not isinstance(alert, dict) or alert.get("status") not in ("firing", "resolved"):
                raise ValueError("Invalid alert status")
            labels = alert.get("labels")
            if not isinstance(labels, dict):
                raise ValueError("Invalid alert labels")
            if alert["status"] == "resolved" or labels.get("alertname") != self.config.get("alert_name", "NATEgressFailure"):
                ignored += 1
                continue
            az = labels.get("az")
            if not isinstance(az, str) or az not in self.targets:
                raise ValueError("Unknown alert AZ")
            value = alert.get("startsAt")
            if not isinstance(value, str):
                raise ValueError("Missing alert startsAt")
            started = datetime.fromisoformat(value)
            if started.tzinfo is None or not 0 < started.timestamp() <= time() + 5:
                raise ValueError("Invalid alert startsAt")
            zones[az] = max(zones.get(az, 0), started.timestamp())
        accepted = []
        if zones:
            with self.lock:
                incidents, resource = self.state.load()
                for az, started in zones.items():
                    previous = incidents.get(az, {})
                    if previous and (previous["phase"] not in ("complete", "held") or started <= previous["started"]):
                        continue
                    if self.default_route(self.routes(az))[0] != self.targets[az]["network_interface_id"]:
                        continue
                    incidents[az] = {
                        "phase": "checking", "started": started, "since": time(),
                        "instance_id": self.targets[az]["instance_id"],
                    }
                    accepted.append(az)
                if accepted:
                    self.state.save(incidents, resource)
        return {"accepted": accepted, "ignored_alerts": ignored + len(zones) - len(accepted)}

    def routes(self, az):
        route_table = self.targets[az]["route_table_id"]
        tables = self.ec2.describe_route_tables(RouteTableIds=[route_table])["RouteTables"]
        if len(tables) != 1 or tables[0].get("VpcId") != self.config["vpc_id"] or tables[0].get("RouteTableId") != route_table:
            raise RuntimeError("Unexpected route table")
        return {
            route["DestinationCidrBlock"]: (route.get("NetworkInterfaceId"), route.get("State"))
            for route in tables[0]["Routes"] if "DestinationCidrBlock" in route
        }

    @staticmethod
    def default_route(routes):
        return routes.get(DEFAULT_ROUTE, (None, None))

    @staticmethod
    def uses_nat(routes, destinations, eni, *, active=True, exact_prefix=None):
        for destination in destinations:
            ip = ip_address(destination.split(":")[0])
            matches = [ip_network(cidr) for cidr in routes if ip in ip_network(cidr)]
            if not matches:
                return False
            selected = max(matches, key=lambda network: network.prefixlen)
            if exact_prefix is not None and selected.prefixlen != exact_prefix:
                return False
            selected_eni, state = routes[str(selected)]
            if selected_eni != eni or (active and state != "active"):
                return False
        return bool(destinations)

    def ec2_status(self, az):
        target = self.targets[az]
        reservations = self.ec2.describe_instances(InstanceIds=[target["instance_id"]])["Reservations"]
        instances = [instance for reservation in reservations for instance in reservation.get("Instances", [])]
        if len(instances) != 1:
            return None, False
        instance = instances[0]
        if not (
            instance.get("InstanceId") == target["instance_id"]
            and instance.get("VpcId") == self.config["vpc_id"]
            and instance.get("Placement", {}).get("AvailabilityZone") == az
            and target["network_interface_id"] in [eni.get("NetworkInterfaceId") for eni in instance.get("NetworkInterfaces", [])]
        ):
            return None, False
        state = instance.get("State", {}).get("Name")
        statuses = self.ec2.describe_instance_status(InstanceIds=[target["instance_id"]], IncludeAllInstances=True)["InstanceStatuses"]
        healthy = (
            state == "running"
            and instance.get("SourceDestCheck", True) is False
            and len(statuses) == 1
            and statuses[0].get("InstanceId") == target["instance_id"]
            and statuses[0].get("InstanceState", {}).get("Name") == "running"
            and statuses[0].get("SystemStatus", {}).get("Status") == "ok"
            and statuses[0].get("InstanceStatus", {}).get("Status") == "ok"
        )
        return state, healthy

    def service_probe(self, az, route, eni, *, after=0, healthy=True):
        if not self.uses_nat(route, self.probe_targets, eni, active=healthy, exact_prefix=0):
            return None
        return self.probes.check(az, self.probe_targets, "blackbox-exporter", after=after, healthy=healthy)

    def standby_healthy(self, az, eni):
        return self.service_probe(az, self.routes(az), eni) is not None and self.ec2_status(az)[1]

    def recovered(self, az, routes, eni, *, after):
        if not self.uses_nat(routes, self.recovery_targets, eni, exact_prefix=32):
            return None
        if not self.ec2_status(az)[1]:
            return None
        return self.probes.check(
            az, self.recovery_targets, "blackbox-nat-recovery", after=after, healthy=True,
        )

    def replace_default(self, az, expected_eni, new_eni):
        # 적용 직전에 기본 경로를 다시 읽어 운영자가 바꾼 경로를 덮지 않는다.
        if self.default_route(self.routes(az))[0] != expected_eni:
            return
        self.writes.replace_route(
            RouteTableId=self.targets[az]["route_table_id"],
            DestinationCidrBlock=DEFAULT_ROUTE, NetworkInterfaceId=new_eni,
        )

    def advance(self, az, incident, transition):
        target = self.targets[az]
        standby_az = target["failover_az"]
        primary_eni = target["network_interface_id"]
        standby_eni = self.targets[standby_az]["network_interface_id"]
        routes = self.routes(az)
        current, route_state = self.default_route(routes)
        phase = incident["phase"]
        elapsed = time() - incident["since"]
        if incident["instance_id"] != target["instance_id"] or current not in (primary_eni, standby_eni):
            transition("held")
            return

        if phase in ("checking", "confirmed", "switching"):
            if phase == "switching" and (current, route_state) == (standby_eni, "active"):
                transition("draining")
            elif elapsed > SWITCH_TIMEOUT or current != primary_eni:
                transition("held")
            elif (
                self.service_probe(az, routes, primary_eni, after=incident["started"], healthy=False) is not None
                and self.ec2_status(az)[0] is not None
            ):
                if phase == "checking":
                    transition("confirmed")
                    logging.info("%s NAT %s 장애 확인", az, target["instance_id"])
                elif self.standby_healthy(standby_az, standby_eni):
                    if phase == "confirmed":
                        transition("switching")
                    self.replace_default(az, primary_eni, standby_eni)
            return

        if phase == "draining":
            if current != standby_eni:
                transition("held")
                return
            if self.service_probe(az, routes, standby_eni, after=incident["since"]) is None:
                return
            if not self.standby_healthy(standby_az, standby_eni):
                return
            if any(self.default_route(self.routes(zone))[0] == primary_eni for zone in self.targets):
                return
            if self.ec2_status(az)[0] != "running":
                return
            # 먼저 저장해 중복 웹훅이나 Pod 재시작에도 한 장애에서 한 번만 재부팅
            transition("rebooting")
            self.writes.reboot_instances(InstanceIds=[target["instance_id"]])
            return

        if phase in ("rebooting", "returning"):
            if phase == "returning" and current == primary_eni:
                transition("verifying")
                return
            if current != standby_eni or (phase == "returning" and elapsed > SWITCH_TIMEOUT):
                transition("held")
                return
            after = incident["since"] + REBOOT_GRACE_SECONDS if phase == "rebooting" else incident["since"]
            sample = self.recovered(az, routes, primary_eni, after=after)
            if sample is None:
                self.recovery_since.pop(az, None)
                return
            if phase == "rebooting":
                first, last = self.recovery_since.get(az, (sample, sample))
                if sample - last > FRESH_SECONDS:
                    first = sample
                self.recovery_since[az] = (first, sample)
                if sample - first < STABLE_SECONDS:
                    return
                self.recovery_since.pop(az, None)
                transition("returning")
            self.replace_default(az, standby_eni, primary_eni)
            return

        if phase == "verifying":
            if current != primary_eni:
                transition("held")
            elif self.service_probe(az, routes, primary_eni, after=incident["since"]) is not None:
                transition("complete")
            elif (route_state == "blackhole" or elapsed >= SWITCH_TIMEOUT) and self.standby_healthy(standby_az, standby_eni):
                transition("rolling_back")
                self.replace_default(az, primary_eni, standby_eni)
            return

        if phase == "rolling_back":
            if (current, route_state) == (standby_eni, "active"):
                transition("held")
            elif current == primary_eni and self.standby_healthy(standby_az, standby_eni):
                self.replace_default(az, primary_eni, standby_eni)

    def reconcile(self):
        # 각 주기에서 한 번에 한 AZ만 변경하고, 다른 AZ는 그 경로를 다시 읽는다.
        with self.lock:
            incidents, _ = self.state.load()
            for az in self.targets.keys() & incidents.keys():
                snapshot, resource = self.state.load()
                incident = snapshot[az]
                if incident["phase"] in ("complete", "held") or (
                    incident["phase"] == "rebooting" and not self.recovery_targets
                ):
                    continue

                def transition(phase):
                    snapshot[az] = {**incident, "phase": phase, "since": time()}
                    self.state.save(snapshot, resource)

                try:
                    self.advance(az, incident, transition)
                except Exception:
                    # 조회/요청이 불확실하면 다음 주기에 AWS의 실제 상태부터 다시 읽는다.
                    self.recovery_since.pop(az, None)


# Alertmanager webhook과 Kubernetes 상태 확인 요청 처리
def make_server(controller, token, host="0.0.0.0", port=8080):
    if not isinstance(token, str) or len(token) < 32:
        raise ValueError("WEBHOOK_TOKEN must contain at least 32 characters")
    authorization = ("Bearer " + token).encode("utf-8")

    class Handler(BaseHTTPRequestHandler):
        def setup(self):
            super().setup()
            self.connection.settimeout(5)

        def log_message(self, *_args):
            pass

        def send_json(self, status, payload):
            body = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/healthz":
                self.send_json(200, {"status": "ok"})
            else:
                self.send_json(404, {"error": "Not found"})

        def do_POST(self):
            if self.path != "/alerts":
                self.send_json(404, {"error": "Not found"})
                return
            if not hmac.compare_digest(self.headers.get("Authorization", "").encode("utf-8"), authorization):
                self.send_json(401, {"error": "Unauthorized"})
                return
            if self.headers.get("Content-Type", "").split(";")[0].strip().lower() != "application/json":
                self.send_json(415, {"error": "Content-Type must be application/json"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if length <= 0:
                    raise ValueError("Invalid Content-Length")
                if length > MAX_BODY_BYTES:
                    self.send_json(413, {"error": "Payload too large"})
                    return
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                response = controller.process(payload)
            except TimeoutError:
                self.send_json(408, {"error": "Request timed out"})
                return
            except (ValueError, UnicodeDecodeError) as error:
                self.send_json(400, {"error": str(error)})
                return
            except Exception:
                self.send_json(503, {"error": "State lookup failed; retry later"})
                return
            self.send_json(200, response)

    return ThreadingHTTPServer((host, port), Handler)


# 다음 배포 단계에서 ConfigMap·Secret·IRSA 환경을 주입해 실행
def main():
    import boto3
    from botocore.config import Config

    logging.Formatter.converter = gmtime
    logging.basicConfig(
        level=logging.INFO, stream=sys.stdout, format="%(asctime)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S UTC",
    )
    config_path = os.environ.get("NAT_CONTROLLER_CONFIG", "/etc/nat-controller/config.json")
    config = validate_config(json.loads(Path(config_path).read_text(encoding="utf-8")))
    if not os.environ.get("AWS_ROLE_ARN") or not Path(os.environ.get("AWS_WEB_IDENTITY_TOKEN_FILE", "")).is_file():
        raise ValueError("IRSA role and projected ServiceAccount token are required")
    os.environ.setdefault("AWS_EC2_METADATA_DISABLED", "true")
    os.environ.setdefault("AWS_STS_REGIONAL_ENDPOINTS", "regional")
    session = boto3.Session(region_name=config["region"])
    ec2 = session.client("ec2", config=Config(connect_timeout=3, read_timeout=5, retries={"mode": "standard", "total_max_attempts": 2}))
    # 쓰기 요청의 응답이 불확실해도 SDK가 재부팅을 반복 호출하지 않게 한다.
    writes = session.client("ec2", config=Config(connect_timeout=3, read_timeout=5, retries={"mode": "standard", "total_max_attempts": 1}))
    controller = Controller(config, ec2, writes, ProbeResults(), RecoveryState())
    server = make_server(controller, os.environ["WEBHOOK_TOKEN"], port=int(os.environ.get("PORT", "8080")))
    stop = Event()

    def poll():
        while not stop.wait(10):
            try:
                controller.reconcile()
            except Exception:
                controller.recovery_since.clear()

    worker = Thread(target=poll, daemon=True)
    worker.start()
    try:
        server.serve_forever()
    finally:
        stop.set()
        server.server_close()


if __name__ == "__main__":
    main()
