#!/usr/bin/env python3
"""
run_job.py — execute depuis la machine HOTE (section 4.5 du sujet).
Construit et lance `docker exec <master> spark-submit ...` pour chaque job,
et fournit une commande `check` de sante de la stack.

Usage :
    python run_job.py top100 <mois>
    python run_job.py monument <mois> <Titre_Exact>
    python run_job.py circadian <mois>
    python run_job.py check
"""

import argparse
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request

# Doit correspondre a `container_name` du service spark-master des docker-compose.*.yml
MASTER_CONTAINER = "crunch-spark-master"

# Chemins DANS le conteneur apache/spark:3.5.1 (SPARK_HOME=/opt/spark)
SPARK_SUBMIT = "/opt/spark/bin/spark-submit"
JOBS_DIR = "/work/jobs"  # cf. montage ./jobs:/work/jobs
MASTER_URL = "spark://spark-master:7077"  # nom de SERVICE compose, resolu par le DNS docker


def make_run_id(job: str) -> str:
    """run_id = job + timestamp UTC (section 6)."""
    return f"{job}_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"


def submit(job_file: str, job_args: list) -> int:
    cmd = [
        "docker",
        "exec",
        MASTER_CONTAINER,
        SPARK_SUBMIT,
        "--master",
        MASTER_URL,
        "--py-files",
        f"{JOBS_DIR}/lib.py",
        f"{JOBS_DIR}/{job_file}",
    ] + job_args
    print("+", " ".join(cmd))
    return subprocess.call(cmd)


def cmd_top100(month: str) -> int:
    return submit("top100.py", [month, make_run_id("top100")])


def cmd_monument(month: str, title: str) -> int:
    return submit("monument.py", [month, title, make_run_id(f"monument_{title}")])


def cmd_circadian(month: str) -> int:
    return submit("circadian.py", [month, make_run_id("circadian")])


def _http_get(url: str, timeout: float = 5.0):
    """Retourne (code, corps) ou (None, message d'erreur). Pas de dependance a curl."""
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, ""
    except Exception as e:  # connexion refusee, DNS, timeout...
        return None, str(e)


def cmd_check() -> int:
    ok = True

    print("== conteneurs ==")
    subprocess.call(["docker", "ps", "--format", "table {{.Names}}\t{{.Status}}\t{{.Ports}}"])

    print("\n== interfaces web ==")
    endpoints = [
        ("Spark master", "http://localhost:8080"),
        ("History Server", "http://localhost:18080"),
        ("Prometheus", "http://localhost:9090/-/ready"),
        ("Grafana", "http://localhost:3000/api/health"),
        ("cAdvisor", "http://localhost:8085/healthz"),
    ]
    for name, url in endpoints:
        code, body = _http_get(url)
        if code and 200 <= code < 400:
            print(f"  [OK]   {name:<16} {url} -> HTTP {code}")
        else:
            ok = False
            print(f"  [KO]   {name:<16} {url} -> {code or body}")

    print("\n== workers enregistres sur le master ==")
    code, body = _http_get("http://localhost:8080/json/")
    if code == 200:
        try:
            info = json.loads(body)
            alive = [w for w in info.get("workers", []) if w.get("state") == "ALIVE"]
            print(f"  workers ALIVE : {len(alive)}")
            print(f"  coeurs totaux : {info.get('cores', '?')}")
            for w in alive:
                print(f"    - {w.get('id')} {w.get('cores')} coeurs / {w.get('memory')} Mo")
            if not alive:
                ok = False
                print("  [KO] aucun worker enregistre")
        except json.JSONDecodeError:
            ok = False
            print("  [KO] reponse /json/ illisible")
    else:
        ok = False
        print("  [KO] master injoignable")

    print("\n== cibles Prometheus ==")
    code, body = _http_get("http://localhost:9090/api/v1/targets")
    if code == 200:
        try:
            targets = json.loads(body)["data"]["activeTargets"]
            for t in targets:
                job = t["labels"].get("job", "?")
                inst = t["labels"].get("instance", "?")
                health = t.get("health", "?")
                flag = "OK " if health == "up" else "KO "
                if health != "up":
                    ok = False
                print(f"  [{flag}]  {job:<20} {inst:<28} {health}")
                if health != "up" and t.get("lastError"):
                    print(f"           erreur: {t['lastError']}")
            if not targets:
                ok = False
                print("  [KO] aucune cible active")
        except (json.JSONDecodeError, KeyError):
            ok = False
            print("  [KO] reponse /api/v1/targets illisible")
    else:
        ok = False
        print("  [KO] Prometheus injoignable")

    print("\n=> " + ("stack OK" if ok else "stack INCOMPLETE (voir [KO] ci-dessus)"))
    return 0 if ok else 1


def main():
    parser = argparse.ArgumentParser(description="Soumission des jobs crunch")
    sub = parser.add_subparsers(dest="command", required=True)

    p_top100 = sub.add_parser("top100")
    p_top100.add_argument("month")

    p_monument = sub.add_parser("monument")
    p_monument.add_argument("month")
    p_monument.add_argument("title")

    p_circadian = sub.add_parser("circadian")
    p_circadian.add_argument("month")

    sub.add_parser("check")

    args = parser.parse_args()

    if args.command == "top100":
        rc = cmd_top100(args.month)
    elif args.command == "monument":
        rc = cmd_monument(args.month, args.title)
    elif args.command == "circadian":
        rc = cmd_circadian(args.month)
    elif args.command == "check":
        rc = cmd_check()
    else:
        parser.print_help()
        rc = 1

    sys.exit(rc)


if __name__ == "__main__":
    main()
