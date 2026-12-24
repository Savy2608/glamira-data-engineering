# Portfolio review notes

The reviews below were carried out with AI assistants (ChatGPT and Claude) at the author's request. They are not a third-party human audit.

## Course completion work (2026-12-22)

- Compared the project with the course brief and recorded every gap in the [requirement check](project5_requirements.md).
- Added product extraction, a crawler, `dim_product` v2, a data dictionary, and MongoDB VM scripts. The v1 ETL and outputs are unchanged.
- Extraction totals for all seven event types equal the v1 event counts. The v2 key count (19,557) equals the v1 BigQuery table.
- Ran the v2 SQL in DuckDB against the local dimension and the 35,065 v1 checkout lines. It was then run in BigQuery with the same results, and the v1 tables kept their row counts and modification times.
- Recomputed all nine reporting views from their base tables in BigQuery; all matched. `sql/02_dashboard_views.sql` had contained templates with extra columns and now holds the live definitions.
- Found that the top-ranked product is a shipping-label fee and corrected that insight. After review feedback, zero-price items are labeled separately instead of being called non-merchandise, products without any parsed price are `unknown_price`, and four views were added. No existing table or view changed.
- Replaced the v1 screenshot with three screenshots of the current dashboard. They show aggregates only, no account or project names, and no metadata except capture timestamps. Their printed figures match BigQuery.
- Loaded the enriched dimension into a new dataset, `glamira_products_v3`. All 19,557 rows match the local file, the sales join keeps 35,065 lines, and v1 and v2 did not change.
- Added `collect_archive.py`, which read 8,435 product pages from Common Crawl. Two runs stopped on unhandled cases (an index key longer than one read, and a connection cut mid-response); both are fixed and tested, and the checkpoint kept earlier results.
- Added five views in `glamira_products_v3` after review. A new test found that the coverage view could split one source into two rows; it was fixed before the views were created. The live views keep all 35,065 lines, and the item types and priced ranking equal v2.
- Replaced two dashboard screenshots after the dashboard moved to the v3 views. Every printed figure on them matches the views, and the twelve category rows add up to 35,065.
- After reader feedback, drew the README architecture left to right and shortened the README. The details moved to [pipeline details](pipeline_details.md). A second pass merged a shorter draft by ChatGPT and simplified the diagram.
- After more reader feedback, added a CI badge and an MIT license for the code, moved all dependencies into `pyproject.toml`, and removed the one-time publishing script together with its test.
- 139 tests pass: 45 of the 46 earlier tests and 94 new ones. They use synthetic data and no network.
- Ran the VM and MongoDB scripts on a real VM. One fix was needed: granting bucket access now waits until the new service account is visible. All seven comparisons with v1 passed.
- Six distinct product pages were requested during crawler development, some more than once, plus robots.txt files, two sitemap requests and one request to the class URL pattern. Collection stopped at the first bot challenge.

## Final pre-publication review (2026-12-22)

- Reran the 46 tests locally with Python 3.12, PySpark 3.5.10 and Java 19: all passed. Ruff, ShellCheck, actionlint and Bash 3.2 syntax checks were clean.
- Compared the code with the author's original v1 files. The Spark job differs in one line: the default bucket name was removed and `--base` is now required. In local preparation, `assert` statements were replaced with explicit errors. No transformation logic changed.
- Compared the committed evidence with the original local manifests. Values match; two local file paths are omitted from the profile summary.
- Recomputed the event, funnel, geolocation, cart and ambiguous-currency figures from that evidence. Order-key, product and ranking figures come from recorded BigQuery results and were not queried again.
- Corrected the README: added the 6 invalid-IP events missing from the geolocation breakdown, stated that the last day ends at 10:21 UTC, and clarified that a failed run can leave files without a completion report.
- Ran all nine validation queries and six view definitions against Gold tables built by the Spark job from the synthetic test fixture, transpiled from BigQuery SQL to DuckDB. All executed with the expected results. This checks the logic, not BigQuery execution.
- Added a static dashboard screenshot. It contains aggregates only and has no embedded camera or location metadata.
- Found no credentials, real project IDs, bucket names or raw records in the files or Git history.
- Did not access Google Cloud or rerun the pipeline.

The sections below record the earlier review and describe the repository as it was then.

## Earlier review: scope and test results

- Inspected the supplied repository, Git history, code, SQL, deployment scripts, aggregate evidence, and the Office report's XML and relationships.
- The supplied 30 tests passed independently. After adding 16 tests, `make check` passed: **46 tests**, Ruff, and Bash syntax checks. Tested locally with Python 3.12, PySpark 3.5.10 and Java 21. CI is configured for Java 17; the hosted workflow has not been run.
- The Spark end-to-end test uses a tiny hand-authored Bronze fixture. Additional checks cover invalid join keys, unexpected/orphan rows, file count mismatches, explicit cost confirmation, protecting v1, quality report validation, new dataset enforcement, load failure, nine SQL dry-run invocations, and publication confirmation. The cloud CLI tests use stubs, not live services.
- The v1 PySpark ETL source remains byte-for-byte unchanged from the earlier portfolio package. The earlier two local preparation changes replace Python asserts with explicit errors.
- The historical v1 run figures come from the supplied evidence and screenshots. This review did not access GCP, rerun the 41.4M-event pipeline, check a live Looker Studio dashboard, execute a real BigQuery dry run, create a GitHub repository, or run GitHub Actions.

## Changes made

- Use Bash 3.2-compatible Bronze file checks.
- Require fresh run IDs and run-specific BigQuery datasets, validate completion report counts, and refuse an existing target dataset or a partial automatic retry. Load commands stop at the first failure.
- Use create-only object writes for Bronze and versioned Spark scripts. A failed upload or partial load needs human inspection; it is not transactional.
- Split the supplied read-only SQL templates after removing comment lines, check the expected statement count, and use an isolated temporary directory.
- Add an explicit private-publish confirmation and curated-file/history preflight; verify the authenticated GitHub account and repository visibility before pushing. This checker is conservative and does not replace manual inspection or dedicated secret scanning.
- Pin the dependency versions tested independently and document the limitations of the metrics.

## Interpretation and release decisions

- Count reconciliation establishes that all 41,432,473 event rows were retained in Silver and represented in the daily Gold aggregate. It does not prove all fields or all business definitions are valid.
- The shopping funnel reports ratios of aggregated event counts (not session-based conversion). The 48-event gap between checkout-success events and distinct order keys is not proven duplication.
- Revenue is not verified. Of 35,065 checkout item lines, 9,315 have ambiguous currency and 1,130 have missing/rejected currency. No FX conversion or price-times-quantity assumption.
- IP-derived country is not shipping country. Full geolocation match was 40,945,783 of 41,432,473 events (98.83%); this is event-weighted, not a unique-IP match rate.
- The source event ID is retained. HMAC pseudonymization of other IDs is not anonymization. Keep the source data, row-level keys, real configuration, and dashboards private.
- Automated secret checks found no high-confidence matches in the supplied repository. No guarantee is made about unknown secrets, dataset licensing, or permission to share derived material.
- Verify that the actual source archive is the intended snapshot: the old default filename refers to 2019 even though the observed event range is April to June 2020.
- Obtain permission from the course and data provider before switching any repository to public. The MIT license was added on 2026-12-23 and covers the code only. Add only approved, redacted dashboard screenshots after manual review and adjust the publishing allowlist if needed.

The original technical report remains an historical v1 artifact. These notes and the updated README describe the independent review and later deployment helper revisions.
