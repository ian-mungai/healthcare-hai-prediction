# Bootstrap seed

This folder holds the files that a bootstrap run in an empty environment cannot fetch from a publisher or from Amazon Simple Storage Service (S3). They are public captures that only a person could download.

## Sources and terms

These sources and short forms appear in this file:

- **AHRQ**: the Agency for Healthcare Research and Quality and its Compendium of U.S. Health Systems.
- **CMS**: the Centers for Medicare & Medicaid Services.
- **HHS**: the U.S. Department of Health and Human Services.
- **HUD**: the U.S. Department of Housing and Urban Development.
- **MMD**: the CMS Mapping Medicare Disparities tool.
- **WONDER**: the CDC WONDER system (Wide-ranging ONline Data for Epidemiologic Research) of the Centers for Disease Control and Prevention (CDC).
- **ACS**: the American Community Survey.
- **Git LFS**: Git Large File Storage.

## What the folder holds

Git LFS stores the files (`.gitattributes`), except the 34 hospital archives and the HHS hospital capacity file. Those are assets of two GitHub releases (see [Hospital archive release](#hospital-archive-release) and [Release files](#release-files)).

`scripts/quality/repo_checks.py` declares this folder as the one data folder besides the test fixtures and the dbt seeds. The check admits data files there, the 4 AHRQ technical documents (PDF) and no other kind of file. The 34 hospital archives and the HHS file are never committed, so no rule admits them. The writing, front matter and link checks still read the Markdown here.

- The 16 plan input files are in the folder, so a host build reads them from the code archive. They are the 12 MMD browser-history captures, the 3 MMD reference files and `county_adjacency2010.txt`.
- The 10 AHRQ files and the 44 HUD workbooks (76,504,242 bytes) are in the folder and in the code archive.
- The 6 WONDER files are in the folder and in the code archive. They are changed copies of the CDC exports, with every row of 0 deaths hidden ([WONDER exports](#wonder-exports)).
- The 34 hospital archives are never in the code archive. The host downloads them from the seed release after each bootstrap starts. The check passes without them unless `--require-files` is set.
- The HHS hospital capacity file is never in the code archive. The host downloads it from its own release, only for a set that does not hold it.
- The host reads the HUD, WONDER and AHRQ files from this folder alone. It requests none of their addresses.

`manifest.json` lists every expected file, the queue it belongs to and a SHA-256 where a tracked source holds one. In the table below, `<SNAPSHOT_ID>` is the snapshot ID of a unit, which `manifest.json` lists as `unit`:

| Folder | Files | Digest source |
| --- | --- | --- |
| `mmd_browser_history/` | the 12 MMD browser-history CSV captures (plan inputs) | the comparison report in the bundle |
| `mmd_references/` | `codebook_crosswalk.csv`, `countynames.tsv`, `urban.tsv`, which the MMD collector reads to build its requests and derived CSV files | the MMD plan |
| `structure_history/` | `county_adjacency2010.txt`, a Latin-1 text file | the reviewed file vintages (`config/lakehouse/reviewed_file_vintages.json`), whose entry for the file names its SHA-256 |
| `manual_units/<SNAPSHOT_ID>/` | the original of each of the 44 HUD units (its ZIP-COUNTY workbook) as the publisher served it and the changed copy of the text export of each of the 6 WONDER units | the HUD plan for the 44 workbooks, `capture_specs.json` for the 6 copies |
| `manual_units/<SNAPSHOT_ID>/` (AHRQ) | the file of each of the 10 AHRQ Compendium units: the 2016 `.xls`, five `.xlsx` workbooks and four `.pdf` technical documents, saved by the owner in a browser on Nov 8 2026. The 2018 workbook is a copy without its workstation path element. Three further technical documents are left out | the AHRQ plan (SHA-256, size, origin URL) |
| `manual_units/<SNAPSHOT_ID>/` (hospital archives) | the ZIP archive of each of the 34 `main-hai-pdc` units: 33 quarterly releases of the CMS hospital theme (2019 to 2026) and the annual 2026 archive, saved by the owner in a browser on Nov 20 2026 | the SHA-256 that each unit's specification records. The files are release assets listed in `release_assets.json` |
| `manual_units/<SNAPSHOT_ID>/` (HHS) | `rows.csv`, the weekly hospital capacity file of HHS | the SHA-256 that the unit's specification records. The file is a release asset listed in `release_assets.json` |

## HUD workbooks

The 44 workbooks are the ZIP-COUNTY crosswalk files of the 1st quarter of 2010 through the 4th quarter of 2020. The owner saved them in a browser on Sep 28 2026 from the HUD USPS ZIP Code Crosswalk Files page (`https://www.huduser.gov/apps/public/uspscrosswalk/home`). That page needs a HUD User account. To find a workbook there, sign in, choose the crosswalk type `ZIP-COUNTY` and then the year and quarter. The file name `ZIP-COUNTY_<MM><YYYY>.xlsx` holds the last month of the quarter and the year. `config/acquisition/hud_xlsx_plan_2010q1_2020q4.json` binds each workbook by SHA-256 and size.

Terms of use:

- The crosswalk page and its terms were read on Dec 30 2026. HUD's terms of service (`https://www.huduser.gov/portal/dataset/api-terms-of-service.html`) say: "You may not modify or falsely represent content accessed through the API and still claim the source is HUD User." No sentence was found that allows or forbids a copy of the files elsewhere.
- The workbooks here are the publisher's own bytes, unchanged. Name HUD User as the source and never commit a changed workbook.
- The plan sets `model_eligible` to false, so no model approval follows from the seed.

Each workbook holds ZIP codes, county codes and address ratios, no persons. The privacy scan cannot read inside a workbook and lists each one as unreviewed. All 44 were read member by member on Dec 30 2026. The author fields name the program that wrote the file (`OpenSpout`), the comment list is empty and no member holds a person's name, an email address or a user directory path.

## WONDER exports

**The 6 files are changed copies, not the files as CDC gave them.** They hold county-year death counts and rates that the owner saved from the CDC WONDER forms on Sep 28 2026.

- **What was changed:** each row with 0 deaths shows the token `Suppressed` in `Deaths`, `Crude Rate`, both confidence limits and the standard error. CDC hides a count of 1 to 9 in the same way. Every other byte is the same as in the export, the query settings and the notes at the end included.
- **Why:** the CDC data use restrictions forbid publishing a statistic of nine or fewer deaths. CDC hides counts of 1 to 9 but shows 0. This repository is public.
- **How it was made:** `scripts/acquisition/wonder_seed_copy.py` makes each copy from its export. `capture_specs.json` records the SHA-256 and size of the export and of the copy (`seeded_copy`). The receipt of each capture repeats them and is refused when they differ from that record.

| Database | Years | Name | Rows hidden by this project |
| --- | --- | --- | --- |
| D76 | 1999 to 2005 | `wonder_D76_1999_2005.txt` | 7 |
| D76 | 2006 to 2012 | `wonder_D76_2006_2012.txt` | 13 |
| D76 | 2013 to 2019 | `wonder_D76_2013_2019.txt` | 11 |
| D76 | 2020 | `wonder_D76_2020_2020.txt` | 3 |
| D158 | 2018 to 2024 | `wonder_D158_2018_2024.txt` | 10 |
| D158 | 2024 | `wonder_D158_2024_2024.txt` | 1 |

Source: Centers for Disease Control and Prevention, National Center for Health Statistics, National Vital Statistics System, on the CDC WONDER Online Database. D76 is Mortality 1999-2020, released in 2021. D158 is Mortality 2018-2024, released in 2026. Each file ends with the full citation that CDC suggests for it.

The [CDC data use restrictions](https://wonder.cdc.gov/datause.html) apply to these files and to everything made from them:

- Use the data only for statistical reporting and analysis.
- Do not try to identify a person or an establishment, also not by linking the data with other data. Do not disclose or use an identity found by accident. Report it to CDC.
- Do not present or publish a statistic of nine or fewer births or deaths, in any medium. Rates based on such a count are included.
- Do not work out a hidden value.

`python -m scripts.acquisition.check_baseline_run` refuses a seed folder in which an export shows a count of nine or fewer. It finds an export by its column names, read as the export contract reads them, so another file name or other quoting makes no difference. A row passes only with a number of ten or more or a known token. The message names the file and the line, never the number.

A new setup captures the copies and rebuilds `county_year.csv` from them. A hidden row then reads as missing, as a row that CDC hid does. A bucket that already holds the first captures of the exports keeps them: the run stores no copy there and changes no record. A first capture counts as held only when a current storage manifest lists each of its objects at the recorded version. A manifest that cannot be read or that lists no such object fails the run, with the reason in the log. The copy never replaces the export there.

The host accepts only the recorded copy. A new export prints its own query date in its notes, so its SHA-256 differs from the recorded one and the check refuses it, also when every count is the same.

These settings made the six exports. `config/acquisition/wonder_export_plan.json` holds them as data:

1. Open the form of the database. D76 is Underlying Cause of Death, 1999-2020 (`https://wonder.cdc.gov/ucd-icd10.html`). D158 is Underlying Cause of Death, 2018-2024, Single Race (`https://wonder.cdc.gov/ucd-icd10-expanded.html`). Read the data use restrictions and agree to them.
2. Group the results by `County` and then by `Year`. Also request the 95% confidence interval and the standard error of the crude rate.
3. Choose the years of the file from the table above. Leave every other selection at all values.
4. Set rates per `100,000`. For D76, set the rate option `Default intercensal populations for years 2001-2009 (except Infant Age Groups)`.
5. Check `Export Results`, `Show Zero Values` and `Show Suppressed Values`. Clear `Show Totals`.
6. Send the form and rename the saved file to the name in the table above.

## AHRQ units

An AHRQ unit (mode `ahrq_compendium`) is a seed-only unit. It has no derived file and no earlier capture. The run never requests its URL, so `www.ahrq.gov` is not on the approved hosts file. The host binds the seeded file to the AHRQ plan by SHA-256 and size and captures it as it is.

Three cases make only their unit stale: a file absent from the seed, a link instead of a file and a file the plan does not bind. The owner's notice lists the unit. Each unit's specification records when and from where the owner saved the file. The 2018 unit also records the SHA-256 and size of the workbook as saved and the change that made the copy. The plan binds the copy.

Terms of use:

- AHRQ publishes no terms text for these files. Checked on Nov 9 2026: the Compendium 2023 page (`https://www.ahrq.gov/chsp/data-resources/compendium-2023.html`) asks for an internet citation only ("Compendium of U.S. Health Systems, 2023. Agency for Healthcare Research and Quality, Rockville, MD."). The AHRQ disclaimer page has no reuse text. The files carry no copyright, public domain or permission text.
- No reuse license is inferred. A push of the seed publishes the files. The terms stay an open item: settle them before any publication of AHRQ-derived data.

Use rules:

- The data holds hospital and health-system names only, no persons.
- A health system is joint ownership or management, not legal ownership.
- Each vintage reflects systems in its own year or the year before, so read its reference date from the technical document.
- The plan sets `model_eligible` to false, so no model approval follows from the seed.

The owner saved three further technical documents that are not seeded: `chsp_linkage_file_tech_doc.pdf`, `2020-hospital-linkage-techdoc.pdf` and `2023-hospital-linkage-techdoc.pdf`. A text stream of each holds a user directory path and the repository is public. They stay in the owner's download folder and have no unit and no plan entry. The release record `config/acquisition/access_releases_20261108.json` is append-only and counts the owner's 13 downloads (6 workbooks and 7 technical documents), so it stays as written. The plan binds 10 of them. The privacy scan refuses a PDF that holds such a path.

## Hospital archive units

A hospital archive unit (mode `hospital_archive`) is a seed-only unit too. The content delivery network of the publisher refuses a scripted request for these archives (HTTP 403 from the host and from the Mac). So the run never requests their URL. `data.cms.gov` stays on the approved hosts file only for the other units that use it.

The host takes each archive from the seed and captures it as it is, only when three conditions hold:

- Its SHA-256 and size equal the ones that the unit records. The SHA-256 is `receipt_template.expected_sha256` of the specification and the size is the `bytes` of the queue unit.
- It is a ZIP.
- Its members equal the members that its specification lists. The members are read as capture mode reads them: nested archives are expanded within the shared bounds (2 GiB declared in all) and the operating system packaging files (`__MACOSX` folders and `.DS_Store`) do not count.

A mismatch makes only that unit stale and stores nothing. Each unit's specification records when and from where the owner saved the file.

For 33 units the digest equals the one that the stored receipt of the earlier capture records. The annual 2026 archive is the republished one. CMS replaced it (66,861,725 bytes against 43,570,839 when the queue was frozen), so its digest, size and member list come from the owner's download, taken as published. It holds five quarterly archives (Feb 25 2026, May 13 2026, Aug 13 2026, Sep 30 2026 and Nov 12 2026) and a manifest, 316 members in all. Every member that was data stays data.

The queue flag `original_contains_personal_details:private_owner_only:redacted_derivative_only` stays on these units. No code reads it and the Nov 17 2026 classification made these sources Public. The privacy scan does not read inside an archive and lists each one as unreviewed. The owner's 34 downloads were read member by member, nested archives included. No member holds a user directory path. Read a replacement archive the same way before it is added.

## Derived files

A unit's derived file is not seeded: neither a HUD `crosswalk.csv` nor a WONDER `county_year.csv`. The bootstrap rebuilds it on the host from the original with the unit's contract (the HUD workbook contract or the WONDER export contract). It captures the unit only when the SHA-256 and size of the rebuilt file equal the ones that `capture_specs.json` records. For a HUD unit they are in its last capture. For a WONDER unit they are in the record of its changed copy. A mismatch makes the unit stale and stores nothing. The check recomputes this for every HUD workbook and WONDER copy present.

## Manifest digests

An entry without a digest is pending: add the digest when the file is added. No entry is pending. The check refuses a present file without a digest, a file with another digest and a file that the manifest does not list. The five reference documents and the 16 ACS units are not part of the seed. The ACS units move to the Census application programming interface (API) collector. No seed file is pinned in S3.

## Hospital archive release

The 34 hospital archives (578,560,347 bytes) are public assets of one release of this repository, tag `seed-main-hai-pdc-20261120`. The owner ruled out Git LFS, plain Git and the project bucket (decision of Nov 21 2026).

Git tracks only `release_assets.json`. It holds the name, size, SHA-256 and release address of each archive (`https://github.com/ian-mungai/healthcare-hai-prediction/releases/download/<TAG>/<NAME>`, where `<TAG>` is the release tag and `<NAME>` is the archive name). The manifest takes each size from the queue unit and each digest from the unit's specification. The check refuses a manifest that differs from them.

After each bootstrap, the host (`host_inputs.prepare`) downloads every asset that the seed folder lacks through the reviewed transport:

- Each download stays within 2 GiB. The bytes of all the downloads count against the byte cap of the run. The downloads stop at the cutoff of the job. Either limit stops the run before any capture request.
- The host checks the size and SHA-256 of each asset. A missing asset, another size or another digest stops the run before any capture request and places no asset.
- A file already in the seed folder is checked and not downloaded again.
- GitHub answers a download address with one redirect to `release-assets.githubusercontent.com` (checked on Nov 21 2026). The transport follows only that one hop from an address below the release prefix. It keeps the signed query out of every saved record.

The two hosts `github.com` and `release-assets.githubusercontent.com` are on the approved hosts file because the queue holds units whose seed files come from the release. The downloaded archives are untracked (`.gitignore`) and never committed. `python -m scripts.acquisition.build_release_manifest` rebuilds the manifest. Its `--check-files <FOLDER>` option compares a folder of the files with it.

## Release files

A release file (mode `release_file`) is a file whose publisher ended its address. The project publishes its own copy as an asset of a release that holds that file alone, so the release of the hospital archives never changes. `scripts/acquisition/add_release_files.py` holds the tag, the size and the SHA-256 of each file and writes the queue unit. The asset repeats the tag in `release_assets.json`.

There is one release file, the HHS hospital capacity file:

| Fact | Value |
| --- | --- |
| Name | `rows.csv`, 481,497,539 bytes |
| SHA-256 | `b3ef37e7e8d9888ff241caab83ec43be7e26be3c592a5a4e120acbf541edea7f` |
| Content | 1,045,406 data rows and 128 columns, collection weeks that start on Dec 29 2019 to Apr 21 2024 |
| First publisher | HHS, dataset `anag-cw7u`, `https://healthdata.gov/api/views/anag-cw7u/rows.csv?accessType=DOWNLOAD` |
| First retrieved there | Sep 24 2026 |
| Address ended | Dec 10 2026 |
| Release tag | `seed-hhs-hospital-capacity-20261230` |
| Terms | U.S. government work (`https://www.usa.gov/government-works`) |

- **New set:** the host downloads the file once its storage shows that the set lacks it. It checks the size and SHA-256 before use, as for the archives. A release that does not answer stops the run before any capture request. The error names the address and the next step.
- **Receipt:** it names the release as the address of the file. Its scope text says that HHS first published the file, where and when the project first retrieved it and when the address ended. No receipt says that the publisher served this capture.
- **Set that holds the file:** the specification names the retired unit that captured the file from HHS (`first_capture`). A storage manifest of that unit at the bucket root or a completion record of it under `raw/` is enough. The run then asks for nothing and writes nothing for the unit. Its run record counts the unit as `kept`.
- **Later runs:** the file cannot change, so a monthly run does not download it again and never marks it stale.

## Manual-unit handler

The host run calls the manual-unit handler (`manual_units.run`, from `capture_mode.process`) for every approved manual unit: the 34 hospital archives, the 10 AHRQ files, the 44 HUD workbooks, the 6 WONDER exports and the HHS release file. The handler checks each seeded file. The normal capture path stores it: `manual_receipt.py` writes its receipt as a manual download (no HTTP status). Then the unit gets its intent, its objects under `raw/` read back by version and its completion record.

- A unit without a seed file gets a stale record. So does a unit whose file fails its check. The run record lists such a unit (`stale_units` and `missing_units`) and one notice line names it.
- A unit with a verified earlier capture keeps it and does not fail the run. A unit with no verified capture is `missing`. Any run that lists a missing unit fails its evidence check. A bootstrap that fails the check writes no success marker.
- Before the host copies or expands a seeded file, it admits the disk space. The host needs twice the file plus the expansion that its directory declares plus 1 GiB of headroom. A refusal is a stale record with the reason `not_enough_disk_space`. So is a disk that fills while the file is staged.
- The handler rebuilds the derived file of a HUD or WONDER unit before it stores anything ([derived files](#derived-files)). Their receipts follow the storage contract of their own collector.
- The retrieval time of a receipt is the time of the capture from this folder. For a HUD or WONDER unit the download proof also holds the time when the owner saved the original. The receipt of a changed copy says that the file is not the original.
- A unit that failed is checked again by the next run. The run skips it only when its file fails for the same reason within 20 hours.

## Checks

```sh
python -m scripts.acquisition.check_baseline_run                 # manifest, queue binding, digests of present files, LFS rule
python -m scripts.acquisition.check_baseline_run --require-files  # also demands every file without a hold
python -m scripts.acquisition.build_seed_manifest                 # rebuild the manifest from the bundle after a reviewed queue change
```

Every file must pass the privacy scan before it is committed. The continuous integration (CI) jobs fetch the 44 HUD workbooks and the 6 WONDER copies through LFS only where a step reads them: the acquisition test shards, the job that combines them (it runs the check above) and the staging of the code archive. Every other checkout leaves them as pointer files through the Git setting `lfs.fetchexclude`. The code archive grew from 24 MB to 96 MB with the workbooks. Its limit is 512 MiB.
