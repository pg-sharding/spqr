#!/usr/bin/env python3
import argparse
import re
import sys
import time

sys.dont_write_bytecode = True
from check import URL, api, body, check, draft, github, require, run, tags


def wait_for_release(tag, sha):
    endpoint = f"/actions/workflows/release.yaml/runs?event=push&head_sha={sha}"
    deadline = time.monotonic() + 1800
    while time.monotonic() < deadline:
        runs = api(endpoint)["workflow_runs"]
        build = next((r for r in runs if r["head_branch"] == tag), None)
        if build:
            print(build["html_url"], build["status"], flush=True)
            if build["status"] == "completed":
                require(build["conclusion"] == "success", "Release failed. Inspect the run before retrying.")
                return
        time.sleep(20)
    raise SystemExit("Timed out waiting for Release. Inspect Actions and resume without pushing again.")


def verify_assets(tag, assets):
    files = {a["name"]: a for a in assets if a["state"] == "uploaded" and a["size"] > 0}
    names = [f"spqr-router-{tag}-{os}-{arch}.tar.gz"
             for os in ("darwin", "linux") for arch in ("amd64", "arm64")]
    require(len(assets) == 5 and files.keys() == {*names, "SHA256SUMS"}, "Incorrect release assets")
    manifest = github(f"/releases/assets/{files['SHA256SUMS']['id']}", "-H", "Accept: application/octet-stream")
    lines = manifest.splitlines()
    require(len(lines) == len(names), "Unexpected SHA256SUMS entries")
    for name in names:
        digest = files[name]["digest"] or ""
        require(re.fullmatch(r"sha256:[0-9a-f]{64}", digest) and f"{digest[7:]}  {name}" in lines,
                f"Invalid checksum for {name}")


def asset_versions(release):
    return sorted((a["id"], a["name"], a["state"], a["size"], a["digest"]) for a in release["assets"])


def prepare(tag, path, confirm, resume):
    sha, notes, token, release = check(tag, path, resume)
    require(confirm == token, "Version, commit or notes changed. Review the preview again.")
    if not resume:
        if not release:
            release = api("/releases", "-F", "draft=true", "-f", f"tag_name={tag}",
                          "-f", f"target_commitish={sha}", "-f", f"name={tag}", "-f", f"body={notes}")
        pending = draft(tag)
        require(pending and pending["id"] == release["id"] and pending["target_commitish"] == sha
                and pending["name"] == tag and body(pending) == notes and not pending["assets"],
                "Draft changed before tag push")
        require(not run("git", "status", "--porcelain"), "Use a clean working tree")
        require(run("git", "rev-parse", "HEAD") == sha == api("/git/ref/heads/master")["object"]["sha"],
                "HEAD or master moved. Start over.")
        run("git", "push", "--no-follow-tags", f"{URL}.git", f"{sha}:refs/tags/{tag}")
    wait_for_release(tag, sha)
    current = draft(tag)
    require(current and current["id"] == release["id"], "Release draft changed")
    verify_assets(tag, current["assets"])
    require(tags().get(tag) == sha, "Release tag changed")
    result = api(f"/releases/{release['id']}")
    require(result["draft"] and not result["prerelease"] and result["tag_name"] == result["name"] == tag
            and body(result) == notes, "Draft verification failed")
    require(asset_versions(result) == asset_versions(current), "Release assets changed during verification")
    print(f"Verified draft {tag} at {sha} with four archives and SHA256SUMS")
    print(result["html_url"])
    print(result["html_url"].replace("/releases/tag/", "/releases/edit/"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Push the approved SPQR tag and prepare its release draft")
    parser.add_argument("tag")
    parser.add_argument("notes")
    parser.add_argument("--confirm", required=True)
    parser.add_argument("--resume", action="store_true", help="Continue after a successful tag push")
    args = parser.parse_args()
    prepare(args.tag, args.notes, args.confirm, args.resume)
