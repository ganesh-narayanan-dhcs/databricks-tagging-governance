# Using Shared Python Helper Functions

## Purpose
This notebook demonstrates how to reuse common Python functions from the repository's `helper_functions` folder instead of copying code between notebooks.

## How It Works
The example locates the deployed `helper_functions` folder, imports selected functions, and runs them with sample values. Results are grouped by text, dates, data tables, checks, and logging. The data-table example uses the active Databricks Spark session.

## Before Running
Open this notebook in the Databricks workspace with the `helper_functions` folder included in the deployed files. The data-table example needs an active compute cluster. The examples use sample data and do not write to database tables.

## Reusing These Helpers
For a bundle job, include `helper_functions` in the bundle deployment and deploy again after helper changes. The job uses its deployed copy; it does not automatically download the latest GitHub code or select a package version.
