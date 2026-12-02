# syntax=docker/dockerfile:1
#
# Multi-stage build. The generic-container dynamic component builds three targets:
#
#   * `build`      — assembles the bundle files. Pre-built in the publish job
#                    ("Build App" step, `--target=build`) to warm the layer cache.
#   * `test`       — installs Python + a JRE (PySpark needs a JVM) + test deps and
#                    runs test.sh. The CircleCI `test` job builds this stage
#                    with `--target=test`; if a test fails the build fails and the PR
#                    fails. Not published.
#   * `production` — the image published to ECR (create_update_app.sh `--target=production`).

# ---------------------------------------------------------------------------
# build stage — assemble bundle files
# ---------------------------------------------------------------------------
FROM alpine:3.24 AS build

WORKDIR /bundle
COPY . .

# ---------------------------------------------------------------------------
# test stage — run PySpark unit tests
# ---------------------------------------------------------------------------
FROM python:3.11-slim-trixie AS test

# PySpark requires a JVM. Spark 4.0 supports Java 17 and 21; this base image
# (Debian trixie) ships JDK 21, which Spark 4.0 fully supports.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless bash findutils \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /bundle

COPY requirements-test.txt ./
RUN pip install --no-cache-dir -r requirements-test.txt

COPY . .

RUN chmod +x test.sh && ./test.sh

# Surface a single, repo-root-relative coverage.xml for the CircleCI `test` job.
# test.sh writes one Cobertura report per bundle under test-results/, each with
# filenames relative to that bundle's own src dir (<source>/bundle/bundles/<b>/src).
# The generic-container component extracts this image to the CI host and publishes
# coverage to qlty (non-gating; coverage.skipErrors: true). qlty validates each
# class filename on disk WITHOUT joining <source>, so rewrite every report's
# filenames to be repo-root-relative (stripping the /bundle WORKDIR prefix), merge
# all packages into one document, and recompute the top-level totals so no bundle's
# coverage is dropped. Writing /coverage.xml lands it at ./coverage.xml on the host
# after extraction. No-op when no reports exist (tests are opt-in).
RUN python3 <<'PYEOF'
import glob
import xml.etree.ElementTree as ET

reports = sorted(glob.glob("test-results/coverage-*.xml"))


def repo_rel(path):
    path = (path or "").strip()
    if path.startswith("/bundle/"):
        path = path[len("/bundle/"):]
    return path.rstrip("/")


if reports:
    lines_valid = lines_covered = branches_valid = branches_covered = 0
    merged_packages = []
    for rep in reports:
        root = ET.parse(rep).getroot()
        srcs = [repo_rel(el.text) for el in root.findall("./sources/source")]
        prefix = (srcs[0] + "/") if srcs and srcs[0] else ""
        for pkg in root.findall("./packages/package"):
            for cls in pkg.findall("./classes/class"):
                cls.set("filename", prefix + cls.get("filename", ""))
            merged_packages.append(pkg)
        lines_valid += int(root.get("lines-valid", "0"))
        lines_covered += int(root.get("lines-covered", "0"))
        branches_valid += int(root.get("branches-valid", "0"))
        branches_covered += int(root.get("branches-covered", "0"))
    line_rate = (lines_covered / lines_valid) if lines_valid else 0.0
    branch_rate = (branches_covered / branches_valid) if branches_valid else 0.0
    cov = ET.Element("coverage", {
        "version": "1.0", "timestamp": "0",
        "lines-valid": str(lines_valid), "lines-covered": str(lines_covered),
        "line-rate": "%.4f" % line_rate,
        "branches-valid": str(branches_valid), "branches-covered": str(branches_covered),
        "branch-rate": "%.4f" % branch_rate, "complexity": "0",
    })
    sources = ET.SubElement(cov, "sources")
    ET.SubElement(sources, "source").text = "."
    packages = ET.SubElement(cov, "packages")
    for pkg in merged_packages:
        packages.append(pkg)
    ET.ElementTree(cov).write("/coverage.xml", encoding="utf-8", xml_declaration=True)
PYEOF

# ---------------------------------------------------------------------------
# production stage — published image
# ---------------------------------------------------------------------------
FROM alpine:3.24 AS production

# Create a non-root user
RUN addgroup -S worker && adduser -S worker -G worker

WORKDIR /bundle

# copy the asset bundle files from the build stage
COPY --from=build /bundle /bundle
# This is not a service
HEALTHCHECK NONE
# Switch to non-root user
USER worker
