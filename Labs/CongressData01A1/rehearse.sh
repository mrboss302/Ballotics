set -euo pipefail
# Only run in a disposable checkout. All pushes target a local bare repository.
root=$PWD
tmp=$(mktemp -d)
git init --bare -q -b master "$tmp/origin"
git init -q -b master "$tmp/release"
git -C release-tree archive HEAD^ | tar -x -C "$tmp/release"
cd "$tmp/release"
git remote add origin "$tmp/origin"
git config user.name Shadow
git config user.email test@example.org
git add .
git commit -qm 'Original master tree'
original=$(git rev-parse HEAD)
git -C "$root/release-tree" archive HEAD | tar -x
git add .
git commit -qm "Production snapshot with reviewed importer"
code=$(git rev-parse HEAD)
git push -q origin HEAD:master
mkdir shadow
cp -R "$root/retained/shadow/raw" shadow/
cp "$root/retained/shadow/candidate/latest-members.json" shadow/raw/
export GITHUB_SHA=$(git rev-parse HEAD)
bash congress_job.sh bootstrap
bash congress_job.sh publish
bash congress_job.sh health
published=$(git rev-parse HEAD)
test "$(git ls-remote origin refs/heads/master | cut -f1)" = "$published"
sha256sum latest-*.json congress-retry.json
cp -R shadow/candidate "$root/closeout-results"
cp -R editions "$root/closeout-editions"
mv shadow bootstrap
export GITHUB_SHA=$published
bash congress_job.sh nightly
bash congress_job.sh publish
bash congress_job.sh health
cp shadow/candidate/manifest.json "$root/closeout-results/nightly.json"
test "$published" = "$(git rev-parse HEAD)"
echo "Scheduled no-op verified"
echo independent > unrelated.txt
git add unrelated.txt
git commit -qm unrelated
git revert --no-edit "$published"
test -f unrelated.txt && test ! -e congress-retry.json
git diff --exit-code "$GITHUB_SHA^" HEAD -- latest-members.json latest-votes.json
sha256sum latest-*.json
git revert --no-edit HEAD
git diff --exit-code "$published" HEAD -- latest-members.json latest-votes.json congress-retry.json
test -f unrelated.txt
test -f "editions/119/$(python -c 'import json;print(json.load(open("congress-bootstrap.json"))["edition"])')/edition.json"
echo 'Restored both original and validated recovery points'

git revert --no-commit "$published" "$code"
git commit -qm 'Restore matching importer and workflow'
git diff --exit-code "$original" HEAD -- . ':!unrelated.txt'
test -f unrelated.txt && test ! -f congress-retry.json
git revert --no-edit HEAD
git diff --exit-code "$published" HEAD -- . ':!unrelated.txt'
git push -q origin HEAD:master
export GITHUB_SHA=$(git rev-parse HEAD)
mv shadow scheduled
bash congress_job.sh nightly
bash congress_job.sh publish
bash congress_job.sh health
test -f unrelated.txt
cp shadow/candidate/manifest.json "$root/closeout-results/after-rollback.json"
echo 'Full code and data restoration and post-rollback schedule passed'
