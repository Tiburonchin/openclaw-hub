#!/usr/bin/env python3
"""Extract skills from GitHub repository for OpenClaw."""

import json
import os
import subprocess
from pathlib import Path


def load_config(path):
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def clone_repo(owner, name, target_dir):
    url = f"https://github.com/{owner}/{name}.git"
    dest = os.path.join(target_dir, name)
    print(f"Cloning {url} -> {dest}")
    subprocess.run(["git", "clone", url, dest], capture_output=True, text=True)
    return dest


def parse_skill_md(path):
    content = path.read_text(encoding="utf-8")
    name = path.stem.replace("-", " ").title()
    description = ""
    trigger = "model_decision"

    lines = content.split("\n")
    in_fm = False
    fm = []
    for line in lines:
        s = line.strip()
        if s == "---":
            in_fm = not in_fm
            if not in_fm:
                for fm_line in fm:
                    fm_line = fm_line.strip()
                    if fm_line.startswith("name:"):
                        name = fm_line.split(":", 1)[1].strip().strip('"')
                    elif fm_line.startswith("description:"):
                        description = fm_line.split(":", 1)[1].strip().strip('"')
                    elif fm_line.startswith("trigger:"):
                        trigger = fm_line.split(":", 1)[1].strip().strip('"')
            continue
        if in_fm:
            fm.append(s)

    return {"name": name, "description": description, "trigger": trigger}


def main():
    config = load_config(os.path.join(os.path.expanduser("~"), "Proyectos/openclaw-hub/config/github_skills_config.json"))

    for repo in config.get("github_repositories", []):
        print(f"\nProcessing {repo['owner']}/{repo['name']}")
        dest = clone_repo(repo["owner"], repo["name"], repo.get("target_directory", "."))

        skills_dir = Path(dest) / "skills"
        if not skills_dir.exists():
            print("No skills/ directory found")
            continue

        filter_kw = [k.lower() for k in repo.get("filter_keywords", [])]
        for item in skills_dir.iterdir():
            if item.is_dir():
                skill_md = item / "SKILL.md"
                if not skill_md.exists():
                    continue

                info = parse_skill_md(skill_md)

                # Apply filter if specified
                if filter_kw:
                    text = info["description"].lower()
                    if not any(kw in text for kw in filter_kw):
                        continue

                print(f"  -> {info['name']}")
                # Copy skill to openclaw skills dir
                target = Path(repo["target_directory"]) / info["name"]
                if not target.exists():
                    subprocess.run(["cp", "-r", str(item), str(target)], capture_output=True)
                    print(f"    Copied to {target}")
                else:
                    print(f"    (already exists at {target})")

    print("\nDone! Skills extracted and ready to use.")


if __name__ == "__main__":
    main()