# Migrate hancho-worker into bento-hancho

> **For Hermes:** Use subagent-driven-development skill to implement this plan task-by-task.

**Goal:** Bring zerokrab/hancho-worker (the GPU worker Docker image + bundle) into the
bento-hancho monorepo as a first-class sub-component, eliminating the split-repo overhead
while preserving independent CI/CD for both the Rust service and the worker image.

**Architecture:**
hancho-worker is pure shell/infra (no Rust). It lives as a new top-level directory
`worker/` inside bento-hancho. CI workflows are ported as new workflow files.
The old repo is archived after the migration is smoke-tested.

**Tech Stack:** Bash, Dockerfile, supervisord YAML, GitHub Actions, Cloudflare R2 (bundle upload)

---

## Context

### What is hancho-worker?

A Docker image for GPU worker nodes that join the Hancho ZK-proving network.
It is NOT a Rust crate — it is entirely shell scripts and config templates.

Structure:
  bundle/              -- runtime logic packed as a .tar.zst, fetched at container startup
    setup.sh           -- installs bundle into /storage/, triggers risc0 init
    scripts/           -- run.sh, create-supervisor-conf.sh, init-r0.sh, startup-coordinator.sh,
                          hancho-register.sh, hancho-deregister.sh, setup-postgres.sh
    configs/           -- gost.template.yml, prometheus.template.yml, promtail.template.yml, redis.template.conf
    supervisor/        -- supervisord.conf + templates/*.template.conf (10 services)
  docker/
    worker.dockerfile  -- multi-stage Nvidia CUDA image; binaries extracted from source stages
    entrypoint.sh      -- fetches/updates bundle from R2, then executes run.sh
  testing/
    docker-compose.yml -- local dev: nginx fileserver + hancho-worker
    run.sh             -- builds bundle tarball, starts compose stack

### What hancho-worker CI does

  bundle-upload.yml   -- manual dispatch: tar bundle/ + upload to Cloudflare R2
  docker-worker.yml   -- manual dispatch: build + push ghcr.io/mintybasil/hancho-worker

### What bento-hancho CI does

  ci.yml              -- auto on push/PR: cargo test + integration-test + fmt
  docker.yml          -- auto on push/PR: build+push ghcr.io/zerokrab/bento-hancho
  deploy-grafana.yml  -- auto on push/PR: deploy dashboards via grizzly + Tailscale

### Key env/secret dependencies in hancho-worker CI

  R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_ENDPOINT, R2_BUCKET  (bundle upload)
  Docker: uses ghcr.io with self-hosted runner + buildx cache, pre-downloads gost binary
  Image destination: ghcr.io/mintybasil/hancho-worker (NOTE: different org from bento-hancho)

---

## Migration Strategy

Do NOT add hancho-worker as a Rust workspace member.
Do NOT change the bundle structure or Docker image — zero runtime behaviour change.
DO move the files verbatim, update paths inside CI workflows and docker-compose, then port CI.

---

## Tasks

### Task 1: Create worker/ directory scaffold in bento-hancho

**Objective:** Establish the target directory structure for the migrated worker component.

**Files:**
  Create: worker/README.md          (minimal placeholder, content from hancho-worker README.md)
  Create: worker/AGENTS.md          (content from hancho-worker AGENTS.md)
  Create: worker/bundle/            (directory, populated in Task 2)
  Create: worker/docker/            (directory, populated in Task 3)
  Create: worker/testing/           (directory, populated in Task 4)

**Steps:**

Step 1: In your bento-hancho working copy, create the directory skeleton:
  mkdir -p worker/bundle/scripts worker/bundle/configs worker/bundle/supervisor/templates
  mkdir -p worker/docker worker/testing

Step 2: Copy README.md and AGENTS.md from hancho-worker verbatim into worker/.
  Update any relative paths in AGENTS.md that reference repo-root-relative paths
  (e.g. testing/run.sh -> worker/testing/run.sh).

Step 3: Commit:
  git add worker/
  git commit -m "chore: scaffold worker/ directory for hancho-worker migration"

---

### Task 2: Copy bundle/ contents

**Objective:** Move all bundle scripts, configs, and supervisor templates verbatim.

**Files:**
  Copy all of bundle/ from hancho-worker into worker/bundle/
  Exact file list:
    worker/bundle/setup.sh
    worker/bundle/scripts/run.sh
    worker/bundle/scripts/create-supervisor-conf.sh
    worker/bundle/scripts/init-r0.sh
    worker/bundle/scripts/setup-postgres.sh
    worker/bundle/scripts/startup-coordinator.sh
    worker/bundle/scripts/hancho-register.sh
    worker/bundle/scripts/hancho-deregister.sh
    worker/bundle/configs/gost.template.yml
    worker/bundle/configs/prometheus.template.yml
    worker/bundle/configs/promtail.template.yml
    worker/bundle/configs/redis.template.conf
    worker/bundle/supervisor/supervisord.conf
    worker/bundle/supervisor/templates/tailscale-gost.template.conf
    worker/bundle/supervisor/templates/postgres.template.conf
    worker/bundle/supervisor/templates/redis.template.conf
    worker/bundle/supervisor/templates/prove-agents.template.conf
    worker/bundle/supervisor/templates/exec-agent.template.conf
    worker/bundle/supervisor/templates/aux-agent.template.conf
    worker/bundle/supervisor/templates/rest-api.template.conf
    worker/bundle/supervisor/templates/observability.template.conf
    worker/bundle/supervisor/templates/startup-coordinator.template.conf
    worker/bundle/supervisor/templates/nivida-mps.template.conf

**Steps:**

Step 1: Clone hancho-worker locally (or use GitHub API to fetch each file).
  git clone git@github.com:zerokrab/hancho-worker.git /tmp/hancho-worker

Step 2: Copy bundle contents:
  cp -r /tmp/hancho-worker/bundle/* worker/bundle/

Step 3: No content changes needed — paths inside scripts are /storage/-relative (absolute),
  not relative to the repo root. Verify with:
  grep -r '\.\.' worker/bundle/scripts/   # should return nothing alarming
  grep -r 'bundle/' worker/bundle/scripts/ # should return nothing

Step 4: Commit:
  git add worker/bundle/
  git commit -m "chore: migrate bundle/ from hancho-worker"

---

### Task 3: Copy docker/ contents

**Objective:** Move the Dockerfile and entrypoint into worker/docker/.

**Files:**
  Copy: worker/docker/worker.dockerfile   (from hancho-worker docker/worker.dockerfile)
  Copy: worker/docker/entrypoint.sh       (from hancho-worker docker/entrypoint.sh)

**Steps:**

Step 1: Copy:
  cp /tmp/hancho-worker/docker/worker.dockerfile worker/docker/worker.dockerfile
  cp /tmp/hancho-worker/docker/entrypoint.sh     worker/docker/entrypoint.sh

Step 2: The Dockerfile COPYs the gost binary from the repo root:
  COPY gost /usr/local/bin/gost
  This worked in hancho-worker because the CI downloaded gost to the repo root before build.
  In bento-hancho the Docker build context will be worker/ (not the repo root), so no change
  needed here — the CI workflow (Task 5) will download gost into worker/ before building.

Step 3: Check entrypoint.sh for any hardcoded paths. It should only reference /storage/ and
  environment variables — no repo-relative paths.
  grep '\.\.' worker/docker/entrypoint.sh
  grep 'bundle/' worker/docker/entrypoint.sh  # should only reference runtime R2 URLs

Step 4: Commit:
  git add worker/docker/
  git commit -m "chore: migrate docker/ from hancho-worker"

---

### Task 4: Copy testing/ contents

**Objective:** Move the local dev testing stack into worker/testing/.

**Files:**
  Copy: worker/testing/docker-compose.yml
  Copy: worker/testing/run.sh

**Steps:**

Step 1: Copy:
  cp /tmp/hancho-worker/testing/docker-compose.yml worker/testing/docker-compose.yml
  cp /tmp/hancho-worker/testing/run.sh             worker/testing/run.sh

Step 2: Update docker-compose.yml — the build context path must change.
  In hancho-worker it was: context: .  (repo root) + dockerfile: docker/worker.dockerfile
  In bento-hancho it should be: context: ..  (one level up to worker/) OR context: .
  with dockerfile: docker/worker.dockerfile — depends on whether gost is downloaded to worker/.

  Recommended: context: .  dockerfile: docker/worker.dockerfile
  This means docker-compose is run from worker/, which is what testing/run.sh should do.

Step 3: Update testing/run.sh — it likely changes directory or references paths relative
  to the hancho-worker root. Update any cd or path references to be relative to worker/.

  Check with:
  grep '\.\.' worker/testing/run.sh
  grep 'cd ' worker/testing/run.sh

Step 4: Update AGENTS.md in worker/ to reflect the new test command:
  cd worker && TS_AUTH_KEY=<key> ./testing/run.sh

Step 5: Add testing/worker-storage and testing/fileserver to bento-hancho .gitignore:
  echo "worker/testing/fileserver" >> .gitignore
  echo "worker/testing/worker-storage" >> .gitignore

Step 6: Commit:
  git add worker/testing/ .gitignore
  git commit -m "chore: migrate testing/ from hancho-worker"

---

### Task 5: Port bundle-upload CI workflow

**Objective:** Add .github/workflows/worker-bundle-upload.yml to bento-hancho,
replicating the manual bundle upload from hancho-worker.

**Files:**
  Create: .github/workflows/worker-bundle-upload.yml

**Reference (hancho-worker bundle-upload.yml):**
  - Trigger: workflow_dispatch
  - Steps: checkout, version tag (SHA+timestamp), tar bundle/ into .tar.zst, upload to R2

**New workflow content:**

```yaml
name: Worker Bundle Upload

on:
  workflow_dispatch:

jobs:
  upload:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - name: Generate version tag
        id: version
        run: echo "tag=$(git rev-parse --short HEAD)-$(date +%s)" >> $GITHUB_OUTPUT

      - name: Build bundle tarball
        run: |
          cd worker
          tar --zstd -cf bundle-${{ steps.version.outputs.tag }}.tar.zst bundle/

      - name: Upload bundle to R2
        env:
          AWS_ACCESS_KEY_ID: ${{ secrets.R2_ACCESS_KEY_ID }}
          AWS_SECRET_ACCESS_KEY: ${{ secrets.R2_SECRET_ACCESS_KEY }}
          AWS_DEFAULT_REGION: auto
        run: |
          cd worker
          aws s3 cp bundle-${{ steps.version.outputs.tag }}.tar.zst \
            s3://${{ secrets.R2_BUCKET }}/bundle-${{ steps.version.outputs.tag }}.tar.zst \
            --endpoint-url ${{ secrets.R2_ENDPOINT }}
          echo "${{ steps.version.outputs.tag }}" | \
            aws s3 cp - s3://${{ secrets.R2_BUCKET }}/latest \
            --endpoint-url ${{ secrets.R2_ENDPOINT }}
```

**Steps:**

Step 1: Fetch the exact content of hancho-worker's bundle-upload.yml from GitHub.
  Compare line-by-line to the template above; use the original as the authoritative source.
  Adjust only the `cd` path (from repo root to `cd worker`).

Step 2: Create the file at .github/workflows/worker-bundle-upload.yml.

Step 3: Verify: the secrets R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_ENDPOINT, R2_BUCKET
  must be added to bento-hancho's repository secrets (Settings > Secrets > Actions).
  This is an infra step outside the code PR — document it in the PR description.

Step 4: Commit:
  git add .github/workflows/worker-bundle-upload.yml
  git commit -m "ci: add worker bundle upload workflow"

---

### Task 6: Port docker-worker CI workflow

**Objective:** Add .github/workflows/worker-docker.yml to bento-hancho,
replicating the Docker image build + push for the worker.

**Files:**
  Create: .github/workflows/worker-docker.yml

**Key differences from hancho-worker's docker-worker.yml:**
  - Build context is worker/ (not repo root)
  - Dockerfile path is worker/docker/worker.dockerfile
  - gost binary is downloaded into worker/ (not repo root) before build
  - Image destination stays ghcr.io/mintybasil/hancho-worker (no change — runtime infra
    points at this address; changing it would break all deployed workers)
  - Self-hosted runner requirement preserved (needed for Buildx cache)

**New workflow content (template — verify against original):**

```yaml
name: Worker Docker Build

on:
  workflow_dispatch:

jobs:
  build:
    runs-on: self-hosted
    steps:
      - uses: actions/checkout@v4

      - name: Set up Docker Buildx
        uses: docker/setup-buildx-action@v3

      - name: Login to GitHub Container Registry
        uses: docker/login-action@v3
        with:
          registry: ghcr.io
          username: ${{ github.actor }}
          password: ${{ secrets.GITHUB_TOKEN }}

      - name: Extract metadata
        id: meta
        uses: docker/metadata-action@v5
        with:
          images: ghcr.io/mintybasil/hancho-worker
          tags: |
            type=sha
            type=raw,value=latest,enable=${{ github.ref == 'refs/heads/main' }}

      - name: Download gost binary
        run: |
          # Fetch gost from go-gost/gost releases (same version as hancho-worker)
          # Replace VERSION with the exact version pinned in the original workflow
          curl -L https://github.com/go-gost/gost/releases/download/vVERSION/gost_VERSION_linux_amd64.tar.gz \
            | tar -xz gost
          mv gost worker/gost

      - name: Build and push
        uses: docker/build-push-action@v5
        with:
          context: worker
          file: worker/docker/worker.dockerfile
          push: true
          tags: ${{ steps.meta.outputs.tags }}
          cache-from: type=local,src=/tmp/.buildx-cache
          cache-to: type=local,dest=/tmp/.buildx-cache-new,mode=max

      - name: Rotate cache
        run: |
          rm -rf /tmp/.buildx-cache
          mv /tmp/.buildx-cache-new /tmp/.buildx-cache
```

**Steps:**

Step 1: Fetch the exact content of hancho-worker's docker-worker.yml from GitHub.
  Identify the exact gost version tag used (will be in the curl/release URL).
  Use that version verbatim in the new workflow.

Step 2: Adjust the `context` and `file` paths as shown above.
  Adjust the gost download to place the binary at worker/gost.

Step 3: Verify the Dockerfile COPY instruction matches:
  worker.dockerfile has: COPY gost /usr/local/bin/gost
  With context: worker, Docker resolves this as worker/gost -> /usr/local/bin/gost. Correct.

Step 4: Create .github/workflows/worker-docker.yml.

Step 5: Commit:
  git add .github/workflows/worker-docker.yml
  git commit -m "ci: add worker docker build workflow"

---

### Task 7: Update root .gitignore and Cargo workspace

**Objective:** Ensure worker/ artifacts don't pollute the repo and Cargo doesn't try
to compile worker/ as a workspace member.

**Files:**
  Modify: .gitignore (root)
  Read:   Cargo.toml (root)  -- verify no action needed

**Steps:**

Step 1: Check root Cargo.toml:
  cat Cargo.toml
  Confirm it reads: members = ["crates/hancho"]
  It must NOT become members = ["crates/hancho", "worker"] -- worker has no Cargo.toml.
  No changes needed to Cargo.toml.

Step 2: Add worker-specific ignores to root .gitignore:
  worker/testing/fileserver/
  worker/testing/worker-storage/
  worker/gost                    (downloaded at CI build time, never committed)

  (These may have been added in Task 4 Step 5 — deduplicate as needed.)

Step 3: Commit if any new .gitignore entries were added:
  git add .gitignore
  git commit -m "chore: add worker/ ignores to .gitignore"

---

### Task 8: Wire up path filters in existing bento-hancho CI

**Objective:** Ensure existing bento-hancho CI (ci.yml, docker.yml) does NOT trigger on
changes to worker/ -- these have their own workflows.

**Files:**
  Modify: .github/workflows/ci.yml
  Modify: .github/workflows/docker.yml

**Steps:**

Step 1: Read .github/workflows/ci.yml.
  It currently triggers on paths: crates/**, Dockerfile, Cargo.toml, Cargo.lock, ci.yml.
  Verify that worker/** is NOT in those paths (it isn't by default, so no change needed).
  If there is a catch-all trigger (on: push: with no paths filter), add explicit exclusion:
    paths-ignore:
      - 'worker/**'

Step 2: Read .github/workflows/docker.yml.
  It currently triggers on paths: Dockerfile, docker.yml.
  Similarly verify worker/docker/** won't match. If needed, add paths-ignore.

Step 3: Commit if any changes were made:
  git add .github/workflows/ci.yml .github/workflows/docker.yml
  git commit -m "ci: exclude worker/ from Rust CI path triggers"

---

### Task 9: Open PR and smoke test

**Objective:** Get the migration into a reviewable PR and verify CI passes.

**Steps:**

Step 1: Push the migration branch:
  git push origin migrate/hancho-worker

Step 2: Open a PR from migrate/hancho-worker -> main with title:
  "feat: migrate hancho-worker into monorepo (worker/)"

Step 3: PR description should include:
  - Summary of what moved and where
  - Note that R2 secrets (R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_ENDPOINT, R2_BUCKET)
    must be added to bento-hancho repo secrets before the new worker workflows can run
  - Note that the self-hosted runner must have access to bento-hancho for docker-worker to run
  - Link to hancho-worker repo for reference
  - "Closes / supersedes zerokrab/hancho-worker" callout

Step 4: Verify Rust CI passes (ci.yml) -- the migration adds no Rust code so it should be clean.

Step 5: Do NOT merge until Step 6 is confirmed.

Step 6: After merge, manually trigger worker-bundle-upload and verify bundle lands in R2.
  Then trigger worker-docker and verify image is pushed to ghcr.io/mintybasil/hancho-worker.

---

### Task 10: Archive hancho-worker repo

**Objective:** Prevent further development in the old repo. Redirect contributors.

**Steps:**

Step 1: After bento-hancho main is merged and both workflows have been smoke-tested,
  update hancho-worker README.md to say:
  "This repository has been archived. The hancho-worker component is now part of
   https://github.com/zerokrab/bento-hancho under the worker/ directory."

Step 2: Commit + push that README change to hancho-worker.

Step 3: Archive the hancho-worker repo via GitHub Settings > Danger Zone > Archive this repository.
  This makes it read-only and prevents accidental continued use.

---

## Verification Checklist

Before calling this done:

  [ ] worker/ exists in bento-hancho with bundle/, docker/, testing/ subdirs
  [ ] .github/workflows/worker-bundle-upload.yml and worker-docker.yml are present
  [ ] bento-hancho ci.yml still passes (no Rust regressions)
  [ ] worker-bundle-upload manually triggered and bundle appears in R2
  [ ] worker-docker manually triggered and image pushed to ghcr.io/mintybasil/hancho-worker
  [ ] Root .gitignore covers worker/testing/fileserver, worker/testing/worker-storage, worker/gost
  [ ] R2 secrets added to bento-hancho repo settings (done by infra, not in PR)
  [ ] hancho-worker repo archived with redirect README

---

## What This Does NOT Change

  - Zero changes to any Rust code in crates/
  - Zero changes to the Docker image for bento-hancho (Dockerfile at repo root is untouched)
  - Zero changes to the bundle's runtime behaviour or file structure
  - Zero changes to the ghcr.io/mintybasil/hancho-worker image tag/destination
  - Zero changes to the R2 bundle URL structure (deployed workers won't notice)
