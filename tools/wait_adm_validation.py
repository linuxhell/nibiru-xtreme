"""Keep engine publication behind the matching ADM main validation."""
import base64
import os
import re
import time
import tomllib

from prepare_release import entries, gh, require

REPO = "linuxhell/apocalipse-download-manager"
JOBS = {
    "validate / format / check": {"Verify workspace formatting"},
    "validate / Windows x64 portable": {"Validate", "Build desktop", "Build xtreme backend from the pinned source", "Stage Windows portable"},
    "validate / Linux x64 portable": {"Validate", "Build desktop", "Build xtreme backend from the pinned source", "Build and verify Linux AppImage with pinned backend", "Stage Linux portable"},
    "validate / macOS x64 portable": {"Validate", "Build desktop", "Build xtreme backend from the pinned source", "Stage macOS portable"},
    "validate / Browser extensions test packages": {"Validate extension JavaScript", "Verify real task rows, themes and fixed-window part panels", "Package Chrome, Edge and unsigned Firefox"},
}


def matching_run(runs, sha, workflow):
    if not runs:
        return None
    run = max(runs, key=lambda item: item["id"])
    require(
        run["event"] == "push" and run["head_branch"] == "main"
        and run["head_sha"] == sha and run["workflow_id"] == workflow
        and run["repository"]["full_name"] == REPO
        and run["head_repository"]["full_name"] == REPO
        and run["path"].split("@", 1)[0] == ".github/workflows/release.yml",
        "Untrusted ADM validation provenance",
    )
    require(run["status"] != "completed" or run["conclusion"] == "success", "ADM validation failed")
    return run


def validated_jobs(jobs):
    ready = True
    for name, required in JOBS.items():
        matches = [job for job in jobs if job["name"] == name]
        require(len(matches) <= 1, f"Ambiguous ADM job: {name}")
        if not matches or matches[0]["status"] != "completed":
            ready = False
            continue
        job = matches[0]
        require(job["conclusion"] == "success", f"ADM job failed: {name}")
        passed = {step["name"] for step in job["steps"] if step["status"] == "completed" and step["conclusion"] == "success"}
        require(required <= passed, f"Missing successful ADM steps: {required - passed}")
    return ready


def main():
    engine = os.environ["TARGET_SHA"]
    require(re.fullmatch(r"[0-9a-f]{40}", engine), "Invalid engine SHA")
    sha = gh(f"repos/{REPO}/git/ref/heads/main")["object"]["sha"]
    require(re.fullmatch(r"[0-9a-f]{40}", sha), "Invalid ADM SHA")
    contents = gh(f"repos/{REPO}/contents/apps/desktop/src-tauri/Cargo.toml?ref={sha}")
    manifest = tomllib.loads(base64.b64decode(contents["content"]).decode("utf-8"))
    require(manifest["dependencies"]["nibiru-xtreme"]["rev"] == engine, "ADM pins another engine revision")
    root = f"repos/{REPO}/actions"
    workflow = gh(f"{root}/workflows/release.yml")
    for attempt in range(90):
        require(gh(f"repos/{REPO}/git/ref/heads/main")["object"]["sha"] == sha, "ADM main advanced")
        runs = entries(gh(f"{root}/workflows/{workflow['id']}/runs?branch=main&event=push&head_sha={sha}&per_page=100"), "workflow_runs")
        run = matching_run(runs, sha, workflow["id"])
        if run is not None:
            jobs = entries(gh(f"{root}/runs/{run['id']}/jobs?filter=latest&per_page=100"), "jobs")
            if validated_jobs(jobs):
                with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
                    output.write(f"adm_sha={sha}\n")
                print(f"ADM {sha}: all required validation jobs passed in run {run['id']}", flush=True)
                return
            require(run["status"] != "completed", "ADM run completed without all required validation jobs")
        print(f"Waiting for matching ADM validation ({attempt + 1}/90)", flush=True)
        time.sleep(30)
    raise ValueError("Matching ADM validation did not finish in 45 minutes")


if __name__ == "__main__":
    main()
