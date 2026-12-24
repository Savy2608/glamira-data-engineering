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
| 2.5 | Upload the raw data file to a `raw_…` bucket | Completed | Private bucket; size and CRC32C checksum equal the local file |
| 3.1 | Set up a VM instance | Completed | `e2-standard-2`, Debian 12, 100 GB disk, automatic stop |
| 3.2 | Install MongoDB on the VM | Completed | MongoDB 8.0.40, `03_install_mongodb.sh` |
| 3.3 | Set up security policies | Completed | IAP-only SSH, localhost-only MongoDB with authentication, read-only service account |
| 3.4 | Test the connection | Completed | Authenticated connection works; ports 22 and 27017 are blocked from the internet |
| 4.1 | Import raw data into MongoDB | Completed | 41,432,473 documents, 0 failures ([evidence](evidence/mongodb_summary.json)) |
| 4.2 | Basic MongoDB queries | Completed | [Output](evidence/mongodb_explore.txt) of `explore.js`, aggregates only |
| 4.3 | Document the data structure | Completed | [Data dictionary](data_dictionary.md), from a full profile |
| 4.4 | Create a data dictionary | Completed | [Data dictionary](data_dictionary.md) |
| 5.1 | Install the ip2location library | Completed | Pinned in `pyproject.toml` (`local` extra) |
| 5.2 | Read unique IPs from MongoDB and geolocate | Completed | 3,239,627 IPs; every status count equals v1 |
| 5.3 | Write results to a file and a MongoDB collection | Completed | CSV and `ip_locations` collection, both on the VM |
| 6.1 | Filter six event types for `product_id` (or `viewing_product_id`) and `current_url` | Completed | [Extraction summary](evidence/product_extract_summary.json) |
| 6.2 | Filter `product_view_all_recommend_clicked` for `viewing_product_id` and `referrer_url` | Completed | 16,682 events, same summary |
| 6.3 | Crawl product information; one active product per `product_id` | Partially completed | 8,435 products (43.1%) collected from pages archived between November 2019 and December 2020 ([summary](evidence/product_archive_summary.json)). The live site serves a bot challenge. Coverage is partial, and the course has not confirmed this source |
| 6.4 | Store the data in files for later transformation | Partially completed | Extraction, archive results and the product dimension stored as CSV/Parquet; coverage as in 6.3 |
| 7.1 | Document the setup process | Completed | [Runbook](runbook.md) |
| 7.2 | Verify data quality | Completed | v1 gates, MongoDB reconciliation, [BigQuery verification](evidence/bigquery_verification.json), product checks and automated tests |
| D1 | Deliverable: working VM with MongoDB | Completed | Stopped after the run to save cost; `gcloud compute instances start` restarts it |
| D2 | Deliverable: Python scripts for IP processing | Completed | `glamira_profile.py`, `process_ip_locations.py` |
| D3 | Deliverable: documentation of data structure | Completed | Data dictionary |
| D4 | Deliverable: GitHub repository | Completed | This repository |
| D5 | Workflow: develop locally, push, clone on the VM | Completed | The VM ran a clone of the `project5-completion` branch |

## Product collection result

| Measure | Value |
|---|---:|
| Distinct product IDs in the seven event types | 19,417 |
| With at least one product-page URL | 19,084 |
| Product keys in the v1 dimension | 19,557 |
| Keys that appear only in other event types or carts | 140 |
| Keys with a 2020 page name in `dim_product` v2 | 19,031 (97.3%) |
| of which from a non-English storefront only | 400 |
| Keys with a product category from that name | 14,119 (72.2%) |
| Sales lines before and after the join | 35,065 / 35,065 |
| Sales lines whose product has a 2020 page name | 29,045 (82.8%) |

### Archived product pages

| Measure | Value |
|---|---:|
| Products collected | 8,435 of 19,557 (43.1%) |
| Sold products collected | 3,336 of 5,830 (57.2%) |
| Sales lines whose product was collected | 20,510 of 35,065 (58.5%) |
| With name / SKU / category / image URL | 8,435 / 8,435 / 8,412 / 8,435 |
| From English pages | 6,039 (71.6%) |
| Captured between April 1 and June 4, 2020 | 2,027 (24.0%) |

Product IDs and SKUs are unique. On English pages, all but three names share a word with the page name recorded in the events; those three differ only in accented letters. The top-selling IDs without a page in the archive include the fee (103896), the quotation (97507) and several leading zero-price items.

These figures are for the current build, loaded in BigQuery as `glamira_products_v3` and [compared row by row](evidence/bigquery_verification.json) with the local file. The dashboard uses the v3 views. The earlier `glamira_products_v2` build (18,632 names, 28,137 lines) is kept for reference.

## Why the full crawl has not run

- **robots.txt disallows the class URL pattern** for general crawlers: `/catalog/product/view/id/ID` matches `Disallow: /*/*/*/`. A direct request also returned HTTP 403. The product-page URLs recorded in the events are allowed.
- **Trial:** five product pages on the German, UK and Canadian stores returned the matching `product_id`, a name, a starting price and a currency.
- **Challenge (seen again on a second check the same day):** the first page requested from `www.glamira.com` returned an Akamai bot challenge instead of the product. Collection stopped there.

The crawler treats this as a refusal. It does not solve challenges, imitate a browser or move to another store to avoid the block. A full run needs one of these:

1. Permission or an approved access method from GLAMIRA.
2. A product file supplied by the course.
3. Confirmation from the course that the archived pages and `*_2020` attributes are acceptable instead.

## Lawful ways to fill the gap

| Source | Status | What it gives |
|---|---|---|
| Page names in the 2020 events, all storefronts | Done | Names for 97.3% of products, from the course dataset itself |
| Listed prices on 2020 cart lines | Done | Separates priced, zero-price and unknown-price items (`vw_product_item_type`) |
| Product file from the course | Needs a request | Current attributes, no crawling |
| Access approved by GLAMIRA | Needs a request | Full crawl; at 3 seconds per request, at least 4.8 hours for sold products and 15.9 hours for all |
| Public web archive copies around 2020 (Common Crawl) | Done, 11 crawls | Name, SKU, category and image for 43.1% of products. Used within Common Crawl's terms; the collected catalog is kept private because the content belongs to GLAMIRA |

None of the remaining gap was filled with estimated or generated values.
