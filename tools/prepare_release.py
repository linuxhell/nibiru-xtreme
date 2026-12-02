"""Package trusted main CI artifacts for the exact commit; fail closed."""
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import tempfile
import tomllib
import zipfile

PLATFORMS = {
    "linux-x64": "test (ubuntu-latest, x86_64-unknown-linux-musl, linux-x64, nibiru-xtreme)",
    "windows-x64": "test (windows-latest, x86_64-pc-windows-msvc, windows-x64, nibiru-xtreme.exe)",
    "macos-x64": "test (macos-15-intel, x86_64-apple-darwin, macos-x64, nibiru-xtreme)",
}
COMMON = {"Clippy", "Test", "Release build", "Smoke test", "Upload executable"}
LINUX = {
    "Format", "Independent BitTorrent interoperability",
    "Validate release reuse guards", "Validate full-file comparison harness",
    "Independent ED2K interoperability (aMule)",
}
AUDIT = "Check Cargo.lock against the RustSec advisory database"
LIMIT = 128 * 1024 * 1024


def require(ok, message):
    if not ok:
        raise ValueError(message)


def gh(endpoint):
    return json.loads(subprocess.check_output(["gh", "api", endpoint]))


def entries(response, key):
    items = response[key]
    require(len(items) == response["total_count"], "Incomplete API response")
    return items


def trusted_run(runs, repo, sha, workflow, trigger=None):
    require(runs, "No main CI for this commit")
    run = max(runs, key=lambda item: item["id"])
    require(trigger is None or run["id"] == trigger, "Obsolete CI trigger")
    require(
        run["event"] == "push" and run["head_branch"] == "main"
        and run["head_sha"] == sha and run["workflow_id"] == workflow
        and run["repository"]["full_name"] == repo
        and run["head_repository"]["full_name"] == repo
        and run["path"].split("@", 1)[0] == ".github/workflows/ci.yml",
        "Untrusted CI provenance",
    )
    require(run["status"] == "completed" and run["conclusion"] == "success", "Latest CI not green")
    return run


def check_jobs(jobs):
    def check(name, required):
        matches = [job for job in jobs if job["name"] == name]
        require(len(matches) == 1, f"Missing or ambiguous job: {name}")
        job = matches[0]
        require(job["status"] == "completed" and job["conclusion"] == "success", f"Failed job: {name}")
        passed = {step["name"] for step in job["steps"] if step["status"] == "completed" and step["conclusion"] == "success"}
        require(required <= passed, f"Missing successful steps: {required - passed}")
    for platform, name in PLATFORMS.items():
        check(name, COMMON | (LINUX if platform == "linux-x64" else set()))
    audits = [job["name"] for job in jobs if job["name"] in ("audit", "audit / audit")]
    require(len(audits) == 1, "Missing or ambiguous strict audit")
    check(audits[0], {AUDIT})


def artifact_for(artifacts, platform, run):
    matches = [item for item in artifacts if item["name"] == f"nibiru-{platform}"]
    require(len(matches) == 1, f"Missing or ambiguous artifact: {platform}")
    item = matches[0]
    source = item["workflow_run"]
    require(
        source["id"] == run["id"] and source["head_sha"] == run["head_sha"]
        and source["head_branch"] == "main"
        and source["repository_id"] == run["repository"]["id"]
        and source["head_repository_id"] == run["head_repository"]["id"],
        "Artifact provenance mismatch",
    )
    require(not item["expired"] and 0 < item["size_in_bytes"] <= LIMIT, "Invalid artifact size or expiry")
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", item.get("digest") or ""), "Missing artifact digest")
    return item


def verified_binary(raw, digest, filename):
    require(0 < len(raw) <= LIMIT, "Invalid archive size")
    require("sha256:" + hashlib.sha256(raw).hexdigest() == digest, "Archive SHA-256 mismatch")
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        members = archive.infolist()
        require(len(members) == 1 and members[0].filename == filename, "Unexpected archive members")
        member = members[0]
        require(not member.is_dir() and 0 < member.file_size <= LIMIT, "Invalid binary size")
        require(not stat.S_ISLNK(member.external_attr >> 16), "Symlink not allowed")
        return archive.read(member)


def download(repo, item):
    with tempfile.TemporaryFile() as file:
        subprocess.run(["gh", "api", f"repos/{repo}/actions/artifacts/{item['id']}/zip"], stdout=file, check=True)
        require(0 < file.tell() <= LIMIT, "Invalid downloaded archive size")
        file.seek(0)
        return file.read()


def main():
    repo, sha = os.environ["GITHUB_REPOSITORY"], os.environ["TARGET_SHA"]
    require(re.fullmatch(r"[0-9a-f]{40}", sha), "Invalid SHA")
    require(subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip() == sha, "Wrong checkout")
    require(gh(f"repos/{repo}/git/ref/heads/main")["object"]["sha"] == sha, "Main advanced")
    with open("Cargo.toml", "rb") as file:
        version = tomllib.load(file)["package"]["version"]
    tag = os.environ.get("REQUESTED_TAG") or f"v{version}"
    require(tag == f"v{version}" and re.fullmatch(r"v[0-9][0-9A-Za-z.+-]*", tag), "Invalid version tag")
    root = f"repos/{repo}/actions"
    workflow = gh(f"{root}/workflows/ci.yml")
    runs = entries(gh(f"{root}/workflows/ci.yml/runs?branch=main&event=push&head_sha={sha}&per_page=100"), "workflow_runs")
    trigger = os.environ.get("TRIGGER_RUN_ID")
    run = trusted_run(runs, repo, sha, workflow["id"], int(trigger) if trigger else None)
    check_jobs(entries(gh(f"{root}/runs/{run['id']}/jobs?filter=latest&per_page=100"), "jobs"))
    artifacts = entries(gh(f"{root}/runs/{run['id']}/artifacts?per_page=100"), "artifacts")
    assets = Path("assets")
    assets.mkdir()
    for platform in PLATFORMS:
        item = artifact_for(artifacts, platform, run)
        ext = ".exe" if platform == "windows-x64" else ""
        data = verified_binary(download(repo, item), item["digest"], "nibiru-xtreme" + ext)
        name = f"nibiru-xtreme-{version}-{platform}{ext}"
        (assets / name).write_bytes(data)
        (assets / (name + ".sha256")).write_text(f"{hashlib.sha256(data).hexdigest()}  {name}\n")
        print(f"Verified {platform}: run {run['id']}, artifact {item['id']}", flush=True)
    for filename in ("LICENSE", "THIRD_PARTY_NOTICES.md", "LICENSE-APACHE-2.0.txt", "SECURITY.md"):
        shutil.copyfile(filename, assets / filename)
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        output.write(f"tag={tag}\n")
    print(f"Prepared {tag} from {sha}; no rebuild and no publication")


if __name__ == "__main__":
    main()
