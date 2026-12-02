# helper_functions

Shared Python functions intended to be reused across **any** notebook, script, or Databricks
Asset Bundle (DAB) in this repository. Put common, dependency-light logic here (string/date
utilities, data helpers, validation checks, logging wrappers, etc.) instead of copy/pasting the
same code into every bundle's `src/` folder.

## Files in this folder


- `date_helpers.py`: Everyday date work, such as adding days, comparing dates, and producing a
  consistent `YYYY-MM-DD` date value.
- `dataframe_helpers.py`: Simple data-shape helpers. `records_to_columns` works with regular
  Python dictionaries; `select_existing_columns` works with Spark DataFrames and avoids errors
  when an optional column is unavailable.
- `jdbc_helpers.py`: Reads JDBC connection details from Databricks secret scopes and loads source
  data into a Spark DataFrame.
- `logging_helpers.py`: Creates a consistently formatted Python logger and provides a decorator
  that prints UTC start, completion, and error messages around a function call.
- `string_helpers.py`: Text cleanup and formatting, for example changing a column name to
  `snake_case`, making text title case, or shortening a long message.
- `validation_helpers.py`: Checks for missing values or missing columns before processing data.


Keep related functions together in the right file. Do not create one file per small function,
and do not put every helper into one large file.

## What belongs here
- Small, stateless, well-documented functions with no notebook specific side effects
  (no hardcoded catalog/schema names).
- Code that multiple bundles or notebooks already duplicate, or clearly will need to.

## What does NOT belong here
- One-off, pipeline-specific logic, keep that in the owning bundle's `src/` folder.
- Secrets, tokens, or environment specific configuration.

## Folder location and why
This folder lives at the **repository root** (a sibling of `bundles/`), not inside any single
bundle, so it is a single source of truth that every bundle can pull in.

## How to use it from a bundle

1. Include the shared helpers in the deployment. For a bundle directly under `bundles/`,
   add this to its `databricks.yml`, preserving any existing sync settings:

   ```yaml
   sync:
     paths:
       - .
       - ../../helper_functions
   ```

   `.` includes the bundle's own files. The second path includes the repository root helper
   folder. Adjust that path if the bundle is located elsewhere. See the working example in
   [the CDC bundle configuration](../bundles/jdbc-cdc-ingestion-w-helper-functions/databricks.yml).

2. Find the deployed helper folder and import only the functions needed. Add this near the
   beginning of a Python notebook or script:

   ```python
   import sys
   from pathlib import Path

   # Search the current folder and its parents for the shared helpers.
   helper_functions_dir = next(
       (parent / "helper_functions"
        for parent in (Path.cwd(), *Path.cwd().parents)
        if (parent / "helper_functions").is_dir()),
       None,
   )
   if helper_functions_dir is None:
       raise FileNotFoundError("Could not find the helper_functions folder.")

   # Tell Python where to find the shared modules.
   sys.path.insert(0, str(helper_functions_dir))

   from string_helpers import to_snake_case
   print(to_snake_case("My Column Name"))
   ```

   Expected result: `my_column_name`. The search uses Python's current working directory,
   not necessarily the notebook's location. It must start within the deployed folder tree
   containing the helpers; it does not search other repositories or download GitHub files.

   **Why both settings?** `sync.paths` deploys the files; `sys.path` lets Python import them.
   Use Python imports for these `.py` modules rather than notebook `%run` commands.

3. From the bundle folder, validate, review the plan, and deploy before running the job:

   ```bash
   databricks bundle validate --target dev --profile app-dev
   databricks bundle plan --target dev --profile app-dev
   databricks bundle deploy --target dev --profile app-dev
   ```

   These commands use this repository's `dev` target and `app-dev` profile; use your own when
   different. The prefix prevents a local cluster variable from overriding bundle compute.
   Validation checks configuration, not successful Python imports or database access.
   Confirm those by running the deployed job in Databricks **Jobs & Pipelines**.

## Real-world example

The [CDC notebook](../bundles/jdbc-cdc-ingestion-w-helper-functions/cdc-ingestion-w-helper-functions.ipynb)
uses `get_jdbc_config()` and `read_from_jdbc()` from `jdbc_helpers.py`, and `log_step_times()`
from `logging_helpers.py`. 

## Concerns / things to check before relying on this
- **Deployment paths**: syncing folders outside the bundle changes the effective sync root.
  Review the deployment plan and test the deployed job after changing sync paths.
- **Compute**: the parent folder lookup works with the current classic compute setup. Serverless
  working directories are not guaranteed; use an explicit deployed path or installed package.
- **Separate deployments**: every consuming bundle must sync the helpers and be redeployed
  after helper changes. **Jobs use their deployed copy, not automatically the latest GitHub code.**
- **Other repositories**: they must obtain and include the helper files in their deployment.
  We are discussing a centrally managed helper library with specific, tested package versions;
  the current solution does not install a wheel or select a package version.
- **Naming collisions**: keep module names distinct. `sys.path.insert(0, ...)` gives this folder
  priority over other import locations, so avoid names that shadow other Python libraries.
