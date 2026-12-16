"""Build broker snapshots and credentials for the nsc PQ migration guide."""
import base64
import json
from pathlib import Path
import subprocess
import sys


root = Path(sys.argv[1]).resolve()


def nsc(*args):
    return subprocess.run(
        ["nsc", "-H", root / "nsc", *args], cwd=root, check=True,
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, text=True, timeout=15,
        stderr=subprocess.STDOUT if args[0] == "validate" else None,
    ).stdout.strip()


def claims(token):
    return json.loads(base64.urlsafe_b64decode(token.split(".")[1] + "=="))


def signing_key(name, algorithm):
    keys = json.loads(nsc("list", "keys", "-AJ"))
    key, = [k["pub"] for k in keys if k["name"] == name and k["signing"] and k["alg"] == algorithm]
    return key


def account():
    return nsc("describe", "account", "-n", "A", "--raw")


def snapshot(step):
    print(f"Validating NSC migration stage {step}", flush=True)
    report = nsc("validate", "-A")
    if not report or "!" in report:
        raise RuntimeError(report)
    operator = nsc("describe", "operator", "--raw")
    token = account()
    acc = claims(token)
    assert acc["sub"] == account_id
    op = claims(operator)
    if step >= 1:
        assert op["sub"].startswith("OPQ2")
        assert (old_operator in op["nats"]["signing_keys"]) == (step < 7)
    if step >= 2:
        assert acc["iss"] == operator_signer
    else:
        assert acc["iss"] == old_operator
    if step >= 3:
        assert acc["nats"]["public_key"].startswith("APQ3")
    else:
        assert "public_key" not in acc["nats"]
    if step >= 4:
        scoped = [k for k in acc["nats"]["signing_keys"] if isinstance(k, dict)]
        copied, = [k for k in scoped if k["role"] == "pq"]
        # NSC fills in unlimited defaults when it re-encodes an existing scope.
        assert copied["template"] == {"subs": -1, "data": -1, "payload": -1, **scope["template"]}
        assert any(k["key"] == old_scope for k in scoped) == (step < 7)
        assert (account_id in acc["nats"]["signing_keys"]) == (step < 7)
    for user in ("u", "s"):
        jwt = nsc("describe", "user", "-a", "A", "-n", user, "--raw")
        identity = claims(jwt)
        if step < 6:
            assert identity["sub"] == old_users[user]
        else:
            assert identity["sub"].startswith("UPQ5" if user == "u" else "UPQ2")
        if step >= 5:
            assert identity["iss"] == (account_signer if user == "u" else scope_signer)
        else:
            assert identity["iss"] == (account_id if user == "u" else old_scope)
        creds = root / "nsc" / "keys" / "creds" / "O" / "A" / f"{user}.creds"
        data = creds.read_text()
        assert jwt in data.splitlines()
        if step in (0, 5, 6):
            (root / f"{step}-{user}.creds").write_text(data)
    (root / f"{step}.conf").write_text(
        f'operator: "{operator}"\nresolver: MEMORY\nresolver_preload: {{ {account_id}: "{token}" }}\n'
        f'tls {{ cert_file: "{root}/server.pem", key_file: "{root}/server.key", '
        'curve_preferences: [X25519MLKEM768] }\n'
    )


nsc("add", "operator", "-n", "O", "--alg", "ed25519", "--sys=false")
nsc("add", "account", "-n", "A")
nsc("edit", "signing-key", "-a", "A", "--sk", "generate", "--role", "svc", "--allow-pubsub", "odin.>,reply.>")
nsc("add", "user", "-a", "A", "-n", "u")
nsc("add", "user", "-a", "A", "-n", "s", "-K", "svc")
nsc("backup", "-o", root / "backup.json")
old_operator = claims(nsc("describe", "operator", "--raw"))["sub"]
initial = claims(account())
account_id = initial["sub"]
scope = initial["nats"]["signing_keys"][0]
old_scope = scope["key"]
old_users = {u: claims(nsc("describe", "user", "-a", "A", "-n", u, "--raw"))["sub"] for u in ("u", "s")}
snapshot(0)

nsc("reissue", "operator", "--alg", "mldsa44", "--convert-to-signing-key")
nsc("edit", "operator", "--sk", "generate", "--alg", "mldsa44")
operator_signer = signing_key("O", "ml-dsa-44")
snapshot(1)

nsc("edit", "account", "-n", "A", "--resign", "-K", operator_signer)
snapshot(2)

nsc("reissue", "account", "-n", "A", "--alg", "mldsa65", "--convert-to-signing-key", "-K", operator_signer)
snapshot(3)

nsc("edit", "signing-key", "-a", "A", "--copy", "svc", "--role", "pq", "--alg", "mldsa44", "-K", operator_signer)
nsc("edit", "account", "-n", "A", "--sk", "generate", "--alg", "mldsa65", "-K", operator_signer)
account_signer = signing_key("A", "ml-dsa-65")
scope_signer = signing_key("A", "ml-dsa-44")
snapshot(4)

nsc("edit", "user", "-a", "A", "-n", "u", "--resign", "-K", account_signer)
nsc("edit", "user", "-a", "A", "-n", "s", "--resign", "-K", "pq")
snapshot(5)

nsc("reissue", "user", "-a", "A", "-n", "u", "--alg", "mldsa87")
nsc("reissue", "user", "-a", "A", "-n", "s")
snapshot(6)

nsc("edit", "account", "-n", "A", "--rm-sk", old_scope, "--rm-sk", account_id, "-K", operator_signer)
nsc("edit", "operator", "--rm-sk", old_operator)
snapshot(7)

# Removing legacy signers does not revoke the Ed25519 users re-signed in step 5.
for old_user in old_users.values():
    nsc("revocations", "add-user", "-a", "A", "-u", old_user, "-K", operator_signer)
snapshot(8)
