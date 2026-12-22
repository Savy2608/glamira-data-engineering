# Project 5 requirement check

Compared with the UniGap brief "Project 05: Data Collection & Storage Foundation", read on 2026-12-22.
**Completed** needs evidence. **Not verified** means the evidence could not be checked from this repository or the author's current cloud project.

## Checklist

| # | Requirement | Status | Evidence or gap |
|---|---|---|---|
| 1.1 | Create GCP account and project | Completed | Active project with Storage, Dataproc, BigQuery and Compute APIs |
| 1.2 | Learn basic GCP concepts | Not verified | Learning goal; no artifact |
| 1.3 | Download the Glamira dataset | Completed | 41,432,473 documents read from the local archive |
| 2.1 | Create a GCS bucket | Completed | Private regional bucket; public access prevention enforced, uniform access |
| 2.2 | Learn storage classes | Not verified | Learning goal; Standard class is in use |
| 2.3 | Set up authentication | Completed | Authenticated CLI access; a dedicated service account is described for v1 |
| 2.4 | Test file uploads | Completed | Bronze Parquet files are in GCS |
| 2.5 | Upload the raw data file to a `raw_…` bucket | **Missing** | Only pseudonymized data was uploaded. `scripts/vm/01_upload_raw.sh` is ready |
| 3.1 | Set up a VM instance | **Missing** | The project has no VM. `02_create_vm.sh` is ready |
| 3.2 | Install MongoDB on the VM | **Missing** | `03_install_mongodb.sh` is ready |
| 3.3 | Set up security policies | **Missing** | Designed: IAP-only SSH, localhost-only MongoDB with authentication |
| 3.4 | Test the connection | **Missing** | Built into the install script |
| 4.1 | Import raw data into MongoDB | **Missing** | `04_import_bson.sh` checks the document count |
| 4.2 | Basic MongoDB queries | **Missing** | `src/mongodb/explore.js` is written, not run |
| 4.3 | Document the data structure | Completed | [Data dictionary](data_dictionary.md), from a full profile |
| 4.4 | Create a data dictionary | Completed | [Data dictionary](data_dictionary.md) |
| 5.1 | Install the ip2location library | Completed | Pinned in `requirements-local.txt` |
| 5.2 | Read unique IPs from MongoDB and geolocate | Partially completed | Done for 3,239,627 IPs directly from BSON. The MongoDB version is written and unit-tested |
| 5.3 | Write results to a file and a MongoDB collection | Partially completed | File done; collection missing |
| 6.1 | Filter six event types for `product_id` (or `viewing_product_id`) and `current_url` | Completed | [Extraction summary](evidence/product_extract_summary.json) |
| 6.2 | Filter `product_view_all_recommend_clicked` for `viewing_product_id` and `referrer_url` | Completed | 16,682 events, same summary |
| 6.3 | Crawl product information; one active product per `product_id` | Partially completed | Crawler built and tested. A five-product trial succeeded, then the main site served a bot challenge (see below) |
| 6.4 | Store the data in files for later transformation | Partially completed | Extraction and `dim_product` v2 stored as CSV/Parquet; website attributes are empty |
| 7.1 | Document the setup process | Completed | [Runbook](runbook.md) |
| 7.2 | Verify data quality | Completed | v1 gates, product checks and automated tests |
| D1 | Deliverable: working VM with MongoDB | **Missing** | See 3.1 to 4.2 |
| D2 | Deliverable: Python scripts for IP processing | Completed | `glamira_profile.py`, `process_ip_locations.py` |
| D3 | Deliverable: documentation of data structure | Completed | Data dictionary |
| D4 | Deliverable: GitHub repository | Completed | This repository |
| D5 | Workflow: develop locally, push, clone on the VM | Partially completed | Steps are in the runbook; the VM part is missing |

## Product collection result

| Measure | Value |
|---|---:|
| Distinct product IDs in the seven event types | 19,417 |
| With at least one product-page URL | 19,084 |
| Product keys in the v1 dimension | 19,557 |
| Keys that appear only in other event types or carts | 140 |
| Keys with a 2020 page name in `dim_product` v2 | 18,632 (95.3%) |
| Keys with a product category from that name | 14,008 (71.6%) |
| Sales lines before and after the join | 35,065 / 35,065 |
| Sales lines whose product has a 2020 page name | 28,137 (80.2%) |

## Why the full crawl has not run

- **robots.txt disallows the class URL pattern** for general crawlers: `/catalog/product/view/id/ID` matches `Disallow: /*/*/*/`. A direct request also returned HTTP 403. The product-page URLs recorded in the events are allowed.
- **Trial:** five product pages on the German, UK and Canadian stores returned the matching `product_id`, a name, a starting price and a currency.
- **Challenge:** the first product page requested from `www.glamira.com` returned an Akamai bot challenge instead of the product. Collection stopped there.

The crawler treats this as a refusal. It does not solve challenges, imitate a browser or move to another store to avoid the block. A full run needs one of these:

1. Permission or an approved access method from GLAMIRA.
2. A product file supplied by the course.
3. Written confirmation from the course that the `*_2020` attributes are acceptable instead.
