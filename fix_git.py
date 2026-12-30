import subprocess, os

def git(*args, input_data=None, env=None):
    res = subprocess.run(["git", *args], input=input_data, text=True, capture_output=True, env=env, check=True)
    return res.stdout.strip()

hashes = git("rev-list", "--reverse", "4591c09").splitlines()

parent = None
for h in hashes:
    author_name = git("show", "-s", "--format=%an", h)
    author_email = git("show", "-s", "--format=%ae", h)
    author_date = git("show", "-s", "--format=%aI", h)
    committer_name = git("show", "-s", "--format=%cn", h)
    committer_email = git("show", "-s", "--format=%ce", h)
    msg = git("show", "-s", "--format=%B", h)

    env = os.environ.copy()
    env["GIT_AUTHOR_NAME"] = author_name
    env["GIT_AUTHOR_EMAIL"] = author_email
    env["GIT_AUTHOR_DATE"] = author_date
    env["GIT_COMMITTER_NAME"] = committer_name
    env["GIT_COMMITTER_EMAIL"] = committer_email
    env["GIT_COMMITTER_DATE"] = author_date

    if h.startswith("1e501fd"):
        splits = [
            ([".github/"], "add github actions ci/cd and data test workflows"),
            ([".sqlfluff"], "add sqlfluff configuration"),
            (["scripts/"], "format azurite container initialization script"),
            (["."], "add pytest unit tests for telemetry producers and spatial correlator"),
        ]
        git("read-tree", parent)
        for paths, split_msg in splits:
            git("checkout", h, "--", *paths)
            git("add", *paths)
            tree = git("write-tree")
            parent = git("commit-tree", tree, "-p", parent, input_data=split_msg + "\n", env=env)
    else:
        tree = git("show", "-s", "--format=%T", h)
        new_msg = msg[0].lower() + msg[1:] if msg else msg
        parent = git("commit-tree", tree, *(["-p", parent] if parent else []), input_data=new_msg, env=env)

git("reset", "--hard", parent)
