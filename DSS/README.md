# DSS — DSSTox local database

This folder holds the **EPA DSSTox CAS → DTXSID mapping** used by the Quick Hazard Assessment Streamlit app. No API key is required when using this local file.

## Source

- **Dataset:** [DSSTox Identifiers Mapped to CAS Numbers and Names](https://epa.figshare.com/articles/dataset/DSSTox_Identifiers_Mapped_to_CAS_Numbers_and_Names_File_11_14_2016/5588566) (EPA Figshare)
- **Alternative:** [CompTox Chemistry Dashboard Content File – DSSTox](https://figshare.com/articles/dataset/The_CompTox_Chemistry_Dashboard_Content_File_DSSTox2015_10_19/4836413) (Excel)
- **Format:** CSV (preferred) or Excel (`.xlsx`)

## File to use

Place the mapping file in this folder (`DSS/`) with one of these names:

- `cas_dtxsid_mapping.csv` (recommended)
- Any `.csv` or `.xlsx` in `DSS/` — the app will use the first one it finds with valid CAS/DTXSID columns.

Expected columns (names may vary):

- **CAS:** `CASRN` or `CAS`
- **DSSTox ID:** `DTXSID` (or `DSSTox_Substance_Id`)

## Git LFS (for publishing to GitHub)

The DSSTox file can be large. This repo is set up to track it with **Git LFS** so cloning stays fast and GitHub accepts the file.

1. **Install Git LFS** (one-time):  
   [https://git-lfs.com](https://git-lfs.com) — then run:
   ```bash
   git lfs install
   ```

2. **Tracking is already configured** in the repo root `.gitattributes`:
   - `DSS/*.csv` and `DSS/*.xlsx` are tracked with LFS.

3. **Add your file and commit:**
   ```bash
   cp /path/to/your/cas_dtxsid_mapping.csv DSS/
   git add DSS/cas_dtxsid_mapping.csv
   git commit -m "Add DSSTox CAS-DTXSID mapping (LFS)"
   git push
   ```

4. **Clone on another machine:**  
   Run `git lfs install` once, then `git clone` — LFS will pull the file automatically.

## Updating the mapping

1. Download the latest CSV/Excel from EPA (links above).
2. Replace the file in `DSS/` (same name or update the file you use).
3. Commit and push; LFS will store the new version.

## Streamlit Community Cloud (no LFS)

**Streamlit Cloud does not run `git lfs pull`**, so the `.xlsx` files in the repo are only LFS pointers there — the app cannot read them and shows "No local database loaded."

To get DTXSID on the deployed app:

1. **Build a single CSV** (stored in Git, not LFS) from the Excel dumps:
   ```bash
   python scripts/build_dss_csv.py
   ```
   This creates `DSS/cas_dtxsid_mapping.csv`. The DSSTox Excel dumps (`DSSToxDump*.xlsx`) are no longer stored in this repository. If you need to rebuild the CSV, download the DSSTox files from the [EPA CompTox downloadable data page](https://www.epa.gov/comptox-tools/downloadable-computational-toxicology-data) (or the figshare datasets under **Source** above), place the `.xlsx` files in `DSS/`, then run the script. The committed `DSS/cas_dtxsid_mapping.csv` is already built, so this is only needed to refresh it. The repo is set up so this file is **not** in LFS (see `.gitattributes`), so Cloud gets the real file.

2. **Commit and push** the generated CSV:
   ```bash
   git add DSS/cas_dtxsid_mapping.csv
   git commit -m "Add cas_dtxsid_mapping.csv for Streamlit Cloud (non-LFS)"
   git push
   ```

3. Redeploy the app on Streamlit Cloud; it will load the CSV and show DTXSID.

- **Local runs:** The app uses `data/chemical_db.sqlite` when present, otherwise `DSS/cas_dtxsid_mapping.csv` (or another `.csv`/`.xlsx` mapping placed in `DSS/`).  
- **Cloud:** Only the non-LFS CSV is available; the app loads it and skips LFS pointer files.

## 📋 Enhanced DSSTox fields

The app now extracts several DSSTox fields when present in your mapping file, including:

| Field             | Description              | Display location                |
| ----------------- | ------------------------ | ------------------------------- |
| DTXSID            | Substance identifier     | Main view (highlighted)         |
| Preferred name    | Common chemical name     | “DSSTox names” expander         |
| Systematic name   | IUPAC-style name         | “DSSTox names” expander         |
| Molecular formula | Chemical formula         | “DSSTox molecular data” expander|
| Average mass      | Average molecular mass   | “DSSTox molecular data” expander|
| Monoisotopic mass | Exact mass               | “DSSTox molecular data” expander|
| InChI             | Structure identifier     | “DSSTox structure identifiers”  |
| InChI Key         | Hashed InChI             | “DSSTox structure identifiers”  |
| SMILES            | Structure line notation  | “DSSTox structure identifiers”  |

If a column is not present in your file, that field is simply omitted from the UI.

### 📊 Database statistics

When a DSSTox file is loaded, the app sidebar shows:

- Total compounds in the local DSSTox file  
- How many have DTXSID  
- How many have preferred names  
- How many have formulas and structure identifiers  

## If the file is missing

The app runs in **PubChem-only mode**: hazard data still comes from PubChem, but DSSTox-specific fields (DTXSID, DSSTox names, etc.) will not be shown. No DSSTox file or API key is required for basic use.
