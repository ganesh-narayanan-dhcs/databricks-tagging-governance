# Overview

This template repository speeds development of a data product on Databricks by packaging it as an asset bundle.  A 
Databricks asset bundle is an end-to-end definition of a data product. It provides structure for packaging your source 
code (sql, python) alongside some yaml resource files which describe jobs and pipelines.

This repo can contain multiple asset bundles, each of which should be in its own folder under the `/bundles` directory.  A bundle folder
must contain a databricks.yml file, which describes deployment and configuration details for the asset bundle. Note: if multiple bundles exist in
a repository, each is deployed **separately** (distinct argo apps) via the MDE pipelines process.

## Local Development with Databricks

1. Install the Databricks CLI from https://docs.databricks.com/dev-tools/cli/install.html

2. Authenticate to your Databricks workspace (if you have not done so already):
    ```
    $ databricks auth login --host https://<your-workspace-name>.cloud.databricks.com
    ```
    This will trigger an SSO login flow, after which you will be authenticated for that Databricks workspace. You should now have a `.databrickscfg` file in your user root folder (`~/.databrickscfg`) which can contain multiple "profiles" (workspace hosts) that you can use when 
    authenticating to Databricks.  

3. Before deploying a bundle, you can use the Databricks CLI to validate the bundle first.  Example: check the validity of the bundle in a dev environment by running the following command from your bundle folder: 
   `$ databricks bundle validate -t dev`
   
   This will return any warnings or errors that should be addressed before deploying.


4. To deploy your bundle to the dev environment:
    ```
    $ databricks bundle deploy -t dev
    ```
   This will deploy your bundle to your User workspace in Databricks.

5. Optionally, install developer tools such as the Databricks extension for Visual Studio Code from
   https://docs.databricks.com/dev-tools/vscode-ext.html.

6. For documentation on the Databricks Asset Bundles format used
   for this project, and for CI/CD configuration, see
   https://docs.databricks.com/dev-tools/bundles/index.html.


## Unit Testing (optional)

You can unit test the Python (PySpark) logic in your bundles. Tests run automatically
on every PR: the CircleCI `test` job builds the Dockerfile `test` stage
(`docker build --target=test`), which runs `test.sh`. If any test fails, the
build fails and the PR is blocked. Testing is **opt-in** — a repo (or a bundle) with
no test files is a no-op and never blocks a PR.

To add tests:

1. Put pure business logic in a plain, importable `.py` module in your bundle's `src/`
   (no `dlt` import, no `# COMMAND ----` notebook cells), and call it from your pipeline
   code. `@dlt.table` functions and `.sql` files can't be unit tested directly because
   they need the DLT runtime — factor the logic you want to test into a
   `DataFrame -> DataFrame` function.
2. Add pytest files (`test_*.py` / `*_test.py`) under that bundle's own `tests/` directory
   (`bundles/<bundle>/tests/`). Use the shared `spark` fixture from the repo-root
   `conftest.py` (a local `SparkSession`, no Databricks connection required).

### Test layout convention

Tests live **per bundle**, co-located with the code they exercise:

```
bundles/<bundle>/
  src/                # code under test
  tests/              # pytest files for THIS bundle
    fixtures/         # reusable test data for THIS bundle
```

- **Each bundle's tests run in their own isolated pytest process** — `test.sh` runs one
  bundle at a time with only that bundle's `src/` tree on `PYTHONPATH`. This mirrors the
  Databricks runtime (each source file's own directory is on `sys.path`) and stops bundles
  that define the same top-level module name (e.g. two `synthetic_data` packages) or use
  bare imports (`import helpers`) from colliding in one shared path. **Do not add a root
  `tests/` directory, and do not run bare `pytest` from the repo root** — always use
  `./test.sh` (or scope to one bundle, see below).
- **Reusable test data lives under `bundles/<bundle>/tests/fixtures/`** as `.json` (a list
  of row objects) or `.csv` (with a header row). Load it with the `load_fixture` fixture
  instead of inlining large `createDataFrame(...)` literals:

  ```python
  def test_something(load_fixture):
      df = load_fixture("claims_sample.json")
      assert df.count() >= 1
  ```
- **Code under test stays in `bundles/<bundle>/src/`** and is imported by module path,
  e.g. `from silver.transforms import with_age_band`. `test.sh` puts that bundle's `src/`
  (and its subdirectories) on `PYTHONPATH`; the repo-root `conftest.py` only provides the
  `spark` and `load_fixture` fixtures and deliberately does **not** modify `sys.path`.

> This mirrors the layout that `databricks bundle init default-python` scaffolds
> (a `spark` fixture, `fixtures/` + a loader), adapted for a multi-bundle repo. The key
> difference: that scaffold's `spark` fixture uses **Databricks Connect** and needs a
> live workspace/cluster, whereas ours uses a **local JVM SparkSession** so tests run
> hermetically in the CI build container with no credentials.

Run them locally (requires a JDK 17 or 21 — PySpark needs a JVM; Spark 4.0 supports
Java 17 and 21):

```
$ python -m venv .venv && source .venv/bin/activate
$ pip install -r requirements-test.txt
$ bash test.sh                # all bundles, each isolated (exactly as CI runs)
$ bash test.sh <bundle>       # just one bundle, using the SAME per-bundle path as CI
```

> Pin `requirements-test.txt`'s `pyspark` version to your target Databricks Runtime's
> Spark version (DBR 17.3 LTS → Spark 4.0).

## Deploying to Higher Environments
Asset bundles should be tested and run in dev first (see local development above) before building and deploying to a
higher environment.  Once testing is done, create and merge a PR with your changes.  Then create a new release in 
Github; this will build an image using the included Dockerfile and push it to AWS ECR. 