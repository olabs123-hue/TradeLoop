"""Fail-closed guardrails for TradeLoop's LOCAL Docker Compose examples.

Prevents accidental public host port mappings in tracked Compose files.
Does not assess image vulnerabilities, firewalls, TLS, reverse proxies or secrets.
"""
from __future__ import annotations
import argparse
from pathlib import Path
import yaml

LOOPBACKS={"127.0.0.1","[::1]","::1"}

class DeploymentGateError(ValueError):
    pass

def inspect_compose(path: Path) -> list[str]:
    document=yaml.safe_load(path.read_text())
    if not isinstance(document,dict) or not isinstance(document.get("services"),dict):
        raise DeploymentGateError(f"{path}: missing services mapping")
    findings=[]
    for name,service in document["services"].items():
        if not isinstance(service,dict):
            findings.append(f"{path}: service {name} invalid")
            continue
        if service.get("privileged",False):
            findings.append(f"{path}: service {name} must not run privileged")
        for entry in service.get("ports",[]) or []:
            if isinstance(entry,str):
                # All tracked examples must have the explicit host:port:target form;
                # bare "8000:8000" publishes to all interfaces by default.
                address=entry.strip().strip('"').strip("'")
                sections=address.split(":")
                if len(sections)!=3 or sections[0] not in LOOPBACKS:
                    findings.append(f"{path}: {name} port {address!r} is not loopback-only")
            elif isinstance(entry,dict):
                host=str(entry.get("host_ip",""))
                if host not in LOOPBACKS:
                    findings.append(f"{path}: {name} long-form port lacks loopback host_ip")
            else:
                findings.append(f"{path}: {name} unexpected port definition")
    return findings

def audit(root: Path) -> dict:
    paths=sorted(root.glob("compose*.yml"))+sorted(root.glob("compose*.yaml"))
    if not paths:
        raise DeploymentGateError("No Compose files found")
    findings=[]
    for path in paths:
        findings.extend(inspect_compose(path))
    return {"files_checked":len(paths),"safe_local_port_bindings":not findings,
            "violations":findings,"scope":"static Compose guardrails only, NOT approval for public deployment"}

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--root",default=".")
    args=p.parse_args()
    result=audit(Path(args.root))
    print(f"Checked {result['files_checked']} Compose files")
    for finding in result["violations"]:
        print("BLOCKED:",finding)
    if result["violations"]:
        raise SystemExit(1)
    print("PASS: no tracked Compose service exposes a public host port")

if __name__=="__main__":
    main()
