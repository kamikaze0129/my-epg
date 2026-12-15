#!/usr/bin/env python3
"""Mirror main's epg/logos subtree onto the gh-pages branch.

GitHub Pages serves logos at https://kamikaze0129.github.io/my-epg/epg/logos/...
(jsDelivr replacement, 2026-12-15: repo package >50MB makes jsDelivr 403
uncached files). Run after any logo push to main. Reuses existing blob/tree
SHAs, so it is a handful of API calls regardless of logo count.
Pages itself must be enabled once in repo Settings > Pages
(deploy from branch: gh-pages, / root) — the stored token cannot do it.
"""
import json, sys, urllib.request, urllib.error
sys.path.insert(0, "/opt/hatch/skills/skill-creator/bin")
from dynamic_credentials import add_surrogate_to_request, read_json_response

API = "https://api.github.com/repos/kamikaze0129/my-epg"

def api(method, path, data=None):
    body = json.dumps(data).encode() if data is not None else None
    r = urllib.request.Request(API + path, data=body, method=method)
    r.add_header("Accept", "application/vnd.github+json")
    r.add_header("User-Agent", "muse-epg")
    if body:
        r.add_header("Content-Type", "application/json")
    add_surrogate_to_request(r, "custom.github", allowed_hosts=("api.github.com",))
    try:
        with urllib.request.urlopen(r, timeout=120) as resp:
            return resp.status, read_json_response(resp)
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()[:600]

def subtree(tree_sha, name):
    s, t = api("GET", f"/git/trees/{tree_sha}")
    assert s == 200, (s, t)
    for e in t["tree"]:
        if e["path"] == name:
            return e["sha"]
    raise SystemExit(f"{name} not found under {tree_sha}")

def main():
    s, ref = api("GET", "/git/ref/heads/main"); assert s == 200, (s, ref)
    main_sha = ref["object"]["sha"]
    s, commit = api("GET", f"/git/commits/{main_sha}"); assert s == 200
    logos = subtree(subtree(commit["tree"]["sha"], "epg"), "logos")
    s, blob = api("POST", "/git/blobs", {"content": "", "encoding": "utf-8"})
    assert s == 201, (s, blob)
    s, epg_tree = api("POST", "/git/trees", {"tree": [
        {"path": "logos", "mode": "040000", "type": "tree", "sha": logos}]})
    assert s == 201, (s, epg_tree)
    s, top = api("POST", "/git/trees", {"tree": [
        {"path": "epg", "mode": "040000", "type": "tree", "sha": epg_tree["sha"]},
        {"path": ".nojekyll", "mode": "100644", "type": "blob",
         "sha": blob["sha"]}]})
    assert s == 201, (s, top)
    s, gh = api("GET", "/git/ref/heads/gh-pages")
    parents = [gh["object"]["sha"]] if s == 200 else []
    s, new_commit = api("POST", "/git/commits", {
        "message": f"Sync Pages logos from main {main_sha[:7]}",
        "tree": top["sha"], "parents": parents})
    assert s == 201, (s, new_commit)
    if parents:
        s, upd = api("PATCH", "/git/refs/heads/gh-pages",
                     {"sha": new_commit["sha"], "force": True})
    else:
        s, upd = api("POST", "/git/refs",
                     {"ref": "refs/heads/gh-pages", "sha": new_commit["sha"]})
    assert s in (200, 201), (s, upd)
    print(f"gh-pages synced to main {main_sha[:7]} "
          f"(commit {new_commit['sha'][:7]})")

if __name__ == "__main__":
    main()
