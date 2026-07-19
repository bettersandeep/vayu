# OLake Image Build & Deployment

How to build and push `olakego/source-*` Docker images for any olake driver.

---

## Available drivers

| Driver | Image |
|---|---|
| `postgres` | `olakego/source-postgres` |
| `mysql` | `olakego/source-mysql` |
| `mongodb` | `olakego/source-mongodb` |
| `s3` | `olakego/source-s3` |
| `mssql` | `olakego/source-mssql` |
| `oracle` | `olakego/source-oracle` |
| `kafka` | `olakego/source-kafka` |
| `db2` | `olakego/source-db2` (amd64 only) |

---

## Prerequisites

- Docker with buildx: `docker buildx version`
- QEMU for multi-arch: `docker run --rm --privileged multiarch/qemu-user-static --reset -p yes`
- Docker Hub credentials (or ECR — see below)
- Java 17 + Maven (only if building the JAR outside Docker — not needed for the standard flow)

---

## How the build works

The Dockerfile has three stages:

```
java-builder   maven:3.9-eclipse-temurin-17
               builds destination/iceberg/olake-iceberg-java-writer/
               → target/olake-iceberg-java-writer-0.0.1-SNAPSHOT.jar

builder        golang:1.25.8-bookworm
               builds drivers/<DRIVER_NAME>/main.go
               → /olake binary (CGO_ENABLED=0 for all except db2)

runtime-base   debian:bookworm-slim + openjdk-17-jre-headless
               copies /olake binary and the JAR
               final image ENTRYPOINT: ./olake
```

`DRIVER_NAME` build arg selects which driver to compile. Every image ships both the Go binary and the Iceberg JAR regardless of driver.

---

## Building a single image locally

```bash
# Build postgres image for your local architecture
docker build \
  --build-arg DRIVER_NAME=postgres \
  --build-arg DRIVER_VERSION=v1.2.3 \
  --target driver-stage \
  -t olakego/source-postgres:v1.2.3 \
  .

# Run a quick check
docker run --rm olakego/source-postgres:v1.2.3 spec
```

For DB2 (amd64 only, different target stage):
```bash
docker build \
  --build-arg DRIVER_NAME=db2 \
  --build-arg DRIVER_VERSION=v1.2.3 \
  --target db2-stage \
  -t olakego/source-db2:v1.2.3 \
  .
```

---

## Building multi-arch and pushing (linux/amd64 + linux/arm64)

This is how the CI does it. Run from the repo root.

### 1. One-time buildx setup

```bash
docker run --rm --privileged multiarch/qemu-user-static --reset -p yes
docker buildx create --use --name multiarch-builder
docker buildx inspect --bootstrap
```

### 2. Login to Docker Hub

```bash
docker login -u <your-dockerhub-username>
```

### 3. Build and push

```bash
DRIVER=postgres
VERSION=v1.2.3

docker buildx build \
  --platform linux/amd64,linux/arm64 \
  --push \
  --target driver-stage \
  -t olakego/source-${DRIVER}:${VERSION} \
  -t olakego/source-${DRIVER}:latest \
  --build-arg DRIVER_NAME=${DRIVER} \
  --build-arg DRIVER_VERSION=${VERSION} \
  .
```

Swap `DRIVER` for any driver name from the table above. For DB2, use `--platform linux/amd64` and `--target db2-stage`.

---

## Using release-tool.sh

The repo ships `release-tool.sh` which wraps the buildx commands and handles branch-based tagging automatically.

### Required env vars

```bash
export DOCKER_LOGIN=<dockerhub-username>
export DOCKER_PASSWORD=<dockerhub-password>
export DHID=olakego            # Docker Hub org, defaults to olakego
export DRIVER=postgres         # driver to build
export VERSION=v1.2.3          # version tag
```

### Run it

```bash
chmod +x release-tool.sh
./release-tool.sh
```

### How it tags images based on branch

| Branch | `VERSION` format | Tags applied |
|---|---|---|
| `master` | `v1.2.3` (strict semver) | `olakego/source-<driver>:v1.2.3`, `:latest` |
| `staging` | `v1.2.3-rc1` | `olakego/source-<driver>:stag-v1.2.3-rc1`, `:stag-latest` |
| any other | anything | `olakego/source-<driver>:dev-<version>`, `:dev-latest` |

On non-master/staging branches (your local feature branch) there's no version format restriction — use whatever string makes sense, e.g. `VERSION=my-fix-test`.

---

## Triggering via GitHub Actions

The workflow is at `.github/workflows/build-and-release-driver.yml`. Trigger it manually from the Actions tab:

- **driver**: one of `postgres`, `mysql`, `mongodb`, `s3`, `mssql`, `oracle`, `kafka`, `db2`
- **version**: the version string (must be semver `v1.2.3` when run against master)

The workflow runs on a `32gb-runner` (large runner needed for multi-arch QEMU builds).

---

## Pushing to ECR instead of Docker Hub

Replace the Docker Hub login and tag with your ECR registry:

```bash
ECR="123456789012.dkr.ecr.us-east-1.amazonaws.com"

# Login
aws ecr get-login-password --region us-east-1 \
  | docker login --username AWS --password-stdin ${ECR}

# Build and push
DRIVER=postgres
VERSION=v1.2.3

docker buildx build \
  --platform linux/amd64,linux/arm64 \
  --push \
  --target driver-stage \
  -t ${ECR}/olakego/source-${DRIVER}:${VERSION} \
  -t ${ECR}/olakego/source-${DRIVER}:latest \
  --build-arg DRIVER_NAME=${DRIVER} \
  --build-arg DRIVER_VERSION=${VERSION} \
  .
```

Update `olake-helm/values.yaml` (or the prod override) to point at the new ECR tag:

```yaml
olakeWorker:
  connectors:
    postgres:
      image: 123456789012.dkr.ecr.us-east-1.amazonaws.com/olakego/source-postgres
      version: v1.2.3
```

Then deploy with helm (see [`olake-helm/DEPLOYMENT.md`](../olake-helm/DEPLOYMENT.md)).
