#!/usr/bin/env python3
import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path

REPO = "pg-sharding/spqr"
URL = f"https://github.com/{REPO}"
VERSION = re.compile(r"(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2}")


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def run(*args):
    result = subprocess.run(args, stdout=subprocess.PIPE, text=True, timeout=90)
    require(result.returncode == 0, f"{args[0]} failed. Check remote state before retrying.")
    return result.stdout.strip()


def github(path, *args):
    return run("gh", "api", "--hostname", "github.com", f"repos/{REPO}{path}", *args)


def api(path, *args):
    return json.loads(github(path, *args))


def pages(path):
    return [item for page in api(f"/{path}?per_page=100", "--paginate", "--slurp") for item in page]


def tags():
    return {t["name"]: t["commit"]["sha"] for t in pages("tags") if VERSION.fullmatch(t["name"])}


def draft(tag):
    matches = [r for r in pages("releases") if r["tag_name"] == tag]
    require(len(matches) <= 1, f"Multiple releases for {tag}")
    if matches:
        release = matches[0]
        require(release["draft"] and not release["prerelease"], f"{tag} is published or a prerelease")
        return release


def version(tag):
    return tuple(map(int, tag.split(".")))


def body(release):
    return (release["body"] or "").replace("\r\n", "\n").strip()


def check_notes(notes, generated, base, tag):
    intro, _, changes = notes.partition("## What's Changed")
    scope = f"This release covers all changes from **{base}** to **{tag}**."
    require(scope in intro and intro.split(scope)[0].strip(), f"Add highlights followed by: {scope}")
    topics = changes.partition("### New Contributors")[0]
    require(topics.lstrip().startswith("### ") and re.search(r"^- .+", topics, re.M), "Group changes by topic")
    changelog = f"**Full Changelog**: {URL}/compare/{base}...{tag}"
    require(notes.endswith(changelog), "Check the compare link")
    pull = re.escape(URL) + r"/pull/(\d+)[ \t]*$"
    authors = re.findall(r" by @([\w-]+(?:\[bot\])?) in " + pull, generated, re.M)
    require(authors or generated in ("", changelog), "Unexpected generated notes. Inspect the commit range.")
    numbers = {n for _, n in authors}
    require(set(re.findall(pull, generated, re.M)) == numbers, "Check missing PR authors")
    bullets = re.findall(r"^- .+ by @(\S+)((?: #\d+)+)$", topics, re.M)
    credits = [(login, ref[1:]) for login, refs in bullets for ref in refs.split()]
    for login, number in authors:
        require((login, number) in credits, f"Missing attribution for @{login} #{number}")
    refs = re.findall(r"#(\d+)", topics)
    require(len(refs) == len(set(refs)), "Mention each PR once across all topics")
    unknown = set(re.findall(r"#(\d+)", changes)) - numbers
    require(not unknown, f"Check PRs outside the range: {sorted(unknown)}")


def check_ci(sha):
    target = f"branch=master&head_sha={sha}"
    runs = api(f"/actions/runs?event=push&{target}")["workflow_runs"]
    for name in ("build", "linters", "tests", "Docker Image Build"):
        job = next((r for r in runs if r["name"] == name), None)
        if not job and name in ("build", "tests"):
            manual = api(f"/actions/workflows/{name}.yaml/runs?event=workflow_dispatch&{target}")["workflow_runs"]
            require(manual, f"Missing {name} for {sha}. Run gh workflow run {name}.yaml --repo {REPO} --ref master")
            job = manual[0]
        require(job, f"Missing master run for {name}")
        print(name, job["conclusion"] or job["status"], job["html_url"])
        require(job["conclusion"] == "success", f"Check {name} before tagging")


def check(tag, path, resume=False):
    require(VERSION.fullmatch(tag), "Use X.Y.Z without a v prefix")
    require(path is None or Path(path).is_file(), "Provide the approved notes file")
    sha = run("git", "rev-parse", "HEAD")
    require(api("")["permissions"]["push"], f"Need push access to {REPO} to see drafts")
    remote = tags()
    existing = remote.pop(tag, None)
    release = draft(tag)
    if resume:
        require(existing == sha and release, f"Cannot resume {tag} at {sha}")
    else:
        require(not existing, f"{tag} already exists")
        require(api("/git/ref/heads/master")["object"]["sha"] == sha, f"HEAD differs from {REPO} master")
        if release:
            require(release["target_commitish"] == sha and not release["assets"], "Unexpected pending draft")
            print(f"Reusing draft {release['id']} before pushing {tag}")
    base = max(remote, key=version)
    require(version(tag) > version(base), f"Expected a version newer than {base}")
    require(remote[base] != sha, f"No changes since {base}")
    run("git", "merge-base", "--is-ancestor", remote[base], sha)
    print(f"{REPO}  {base}..{tag}  {sha}")
    print(run("git", "log", "--oneline", f"{remote[base]}..{sha}"))
    dirty = run("git", "status", "--porcelain")
    if dirty:
        print("Working tree has changes. Only committed files are included in this preview.")
    image = run("git", "show", f"{sha}:.github/workflows/image-nightly.yaml")
    publishes_images = re.search(r"^  release:\s*\n    types: \[published\]$", image, re.M)
    if not publishes_images:
        print("WARNING: This commit cannot build release images on publication.")
    require(api("/actions/workflows/release.yaml")["state"] == "active", "Release workflow disabled")
    require(api("/actions/workflows/image-nightly.yaml")["state"] == "active", "Image workflow disabled")
    check_ci(sha)
    generated = body(api("/releases/generate-notes", "-f", f"tag_name={tag}",
                         "-f", f"previous_tag_name={base}", "-f", f"target_commitish={sha}"))
    if path is None:
        print(generated)
        return
    notes = Path(path).read_text(encoding="utf-8").strip()
    check_notes(notes, generated, base, tag)
    if release:
        require(release["name"] == tag and body(release) == notes, "Existing draft differs from approved notes")
    if not publishes_images or dirty:
        print(notes)
        raise SystemExit("Preview only. Use a clean checkout with release image support before confirming.")
    token = hashlib.sha256(f"{tag}\n{sha}\n{notes}".encode()).hexdigest()[:16]
    return sha, notes, token, release


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Preview an SPQR release without changing GitHub")
    parser.add_argument("tag")
    parser.add_argument("notes", nargs="?")
    parser.add_argument("--resume", action="store_true", help="Review an already pushed tag at HEAD")
    args = parser.parse_args()
    plan = check(args.tag, args.notes, args.resume)
    if plan:
        print(plan[1])
        print(f"Confirmation for {args.tag} at {plan[0]} with these notes: {plan[2]}")
