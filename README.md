# <picture><source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg"><source media="(prefers-color-scheme: light)" srcset="assets/logo.svg"><img src="assets/logo.svg" alt="Quick Hazard Assessment logo" width="52" height="52" style="vertical-align: middle;" /></picture> Quick Hazard Assessment - Streamlit App

﻿Interactive web app for **chemical hazard assessment** from **PubChem** and **DSSTox local** (no API key required). Part of the [quick_hazard_assessment](https://github.com/glsalierno/quick_hazard_assessment) ecosystem.

Landing page: [Quick Hazard Assessment site](https://glsalierno.github.io/quick-hazard-assessment-app/) (published from `site/` once GitHub Pages is enabled).

[![Streamlit App](https://static.streamlit.io/badges/streamlit_badge_black_white.svg)](https://quick-hazard-assessment-app.streamlit.app)

---

## Try it in your browser

| Option | What you can do |
| --- | --- |
| [Open the classic hosted app](https://quick-hazard-assessment-app.streamlit.app/) | Look up a chemical by CAS number or name. Results use PubChem and DSSTox when the deployment has loaded the mapping. |
| [Open the v2.0 hosted demo](https://quick-hazard-assessment-v2.streamlit.app/) | Try the same lookup plus the REACH/IUCLID demo when its data are available. The demo contains selected dossiers only; missing results do not mean no data exist. See the [v2.0 release notes](https://github.com/glsalierno/quick-hazard-assessment-app/releases/tag/v2.0.0). |
| [Run locally](#run-locally) | Start with PubChem without an API key. Add DSSTox and ToxValDB as needed. For full offline REACH/IUCLID data or optional OPERA integration, follow the [v2.0 local setup](https://github.com/glsalierno/quick-hazard-assessment-app/blob/v2.0.0/README.md). |

**First lookup:** Enter `67-64-1` (acetone), then check the chemical identity, GHS hazard statements, and available properties. You can download the report as CSV.

Streamlit may ask you to sign in before opening a hosted app. If you cannot access it, the local quickstart below does not require a Streamlit account.

---
## Features
- **Input:** CAS number (e.g. `67-64-1`) or chemical name
- **DSSTox local:** CAS to DTXSID lookup from a local mapping file (no EPA API key)
- **PubChem:** Properties, GHS H/P codes with phrase legends, flash point, vapor pressure, IUPAC name, SMILES
- **CAMEO Chemicals NFPA 704:** local desktop sqlite or bundled `data/cameo_nfpa.sqlite` (not a website scrape)
- **Hazard summary:** Short narrative from GHS codes, flash point, and toxicity screening bands
- **Example report:** Bundled **1,3-dioxolane** (CAS `646-06-0`) snapshot that opens without a live PubChem fetch
- **Molecular structure:** 2D rendering at the top of the report (client-side [smiles-drawer](https://github.com/reymond-group/smiles-drawer))
- **Graceful fallback:** If the DSSTox file is missing, the app runs in **PubChem-only** mode
- **Download:** Report as CSV
- **Citation:** Zenodo DOI reminder for research use
*OPERA QSAR is not bundled with either hosted deployment. For optional local use, see the [v2.0 Windows container and OPERA instructions](https://github.com/glsalierno/quick-hazard-assessment-app/blob/v2.0.0/README.md#docker-windows-containers--opera--optional-iuclid).*

---
## Run locally

1. **Clone and enter the repo**
 ```bash
 git clone https://github.com/glsalierno/quick-hazard-assessment-app.git
 cd quick-hazard-assessment-app
 ```

2. **Create a virtual environment and install dependencies** using the commands for your shell.

   **Windows (Command Prompt)**

   ```cmd
   python -m venv .venv
   .venv\Scripts\activate.bat
   python -m pip install -r requirements.txt
   ```

   **Windows (PowerShell)**

   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   python -m pip install -r requirements.txt
   ```

   If PowerShell blocks activation, run the virtual environment's Python directly: `.\.venv\Scripts\python.exe -m pip install -r requirements.txt` and `.\.venv\Scripts\python.exe -m streamlit run app.py`. No system settings need to change.

   **macOS or Linux (bash/zsh)**

   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   python -m pip install -r requirements.txt
   ```
3. **DSSTox mapping (optional but recommended)**
 - Download the [EPA Figshare CAS-DTXSID mapping](https://epa.figshare.com/articles/dataset/DSSTox_Identifiers_Mapped_to_CAS_Numbers_and_Names_File_11_14_2016/5588566) (CSV).
 - Place it in the **`DSS/`** folder (e.g. `DSS/cas_dtxsid_mapping.csv`).
 - See [`DSS/README.md`](DSS/README.md) for column names, Excel support, and update instructions.
 - If the file is missing, the app runs in PubChem-only mode.
4. **Run the app**
 ```bash
 streamlit run app.py
 ```
 Open the URL shown in the terminal (usually http://localhost:8501).

---
## Deploy on Streamlit Community Cloud
1. Push this app to a GitHub repo (e.g. under `quick_hazard_assessment`, in a branch like `feature/streamlit-app` or in a subfolder).
2. Go to [share.streamlit.io](https://share.streamlit.io), sign in with GitHub, and deploy.
3. Set **Main file path** to `app.py` and **Root directory** to the folder that contains `app.py` (e.g. repo root or `GHhaz2`).
4. If you use the DSSTox file: the repo is **Git LFS-ready** (see below). Add the file to `DSS/`, commit, and push; LFS will store it. Or omit it and run in PubChem-only mode.
For your own deployment, update the README's hosted links to match. For DSSTox files that are stored as Git LFS pointers, see the [Streamlit Cloud notes](DSS/README.md#streamlit-community-cloud-no-lfs).

---
## Publishing to GitHub (Git LFS)

The DSSTox mapping in **`DSS/`** can be large. The repo uses **Git LFS** so GitHub accepts it and clones stay fast.

1. **Install Git LFS** (one-time): [git-lfs.com](https://git-lfs.com) to then run:
 ```bash
 git lfs install
 ```
2. **Tracking is already set** in `.gitattributes`: `DSS/*.csv` and `DSS/*.xlsx` are tracked with LFS.
3. **Add your DSSTox file and push:**
 ```bash
 # Copy your mapping into DSS/, then:
 git add DSS/cas_dtxsid_mapping.csv
 git add .
 git commit -m "Add DSSTox mapping (LFS)"
 git push origin main
 ```
4. **New clones:** Run `git lfs install` once on each machine; `git clone` will then pull LFS files automatically.

See **`DSS/README.md`** for download links and update instructions.

---

## Local SQLite database (optional, faster)

For **faster lookups**, you can build a single SQLite database that combines DSSTox identifiers and ToxValDB toxicity data.

1. **One-time setup**
 - Ensure **DSS** has a CAS-DTXSID CSV (e.g. `DSS/cas_dtxsid_mapping.csv`).
 - Optionally place the **COMPTOX ToxValDB Excel** files in
 `COMPTOX_Public (Data Excel Files Folder)/Data Excel Files/` (each `.xlsx` will be read).
2. **Build the database**
 ```bash
 python scripts/setup_chemical_db.py
 ```
 This creates **`data/chemical_db.sqlite`** (DSSTox table and, if Excel files are present, ToxValDB table).
3. **Run the app**
 If `data/chemical_db.sqlite` exists, the app uses it for DSSTox (and ToxValDB when the table is present) and falls back to CSV/API otherwise.

**CAMEO Chemicals NFPA 704** ships as a slim bundled extract (`data/cameo_nfpa.sqlite`, ~970 CAS). If you install [CAMEO Chemicals 3.1.0](https://www.epa.gov/cameo/cameo-chemicals-software), the app prefers that desktop database. Optional override: `CAMEO_SQLITE`. This is local NOAA/EPA data — **not** a scrape of cameochemicals.noaa.gov.

**Performance:** DSSTox lookups drop from seconds (CSV) to milliseconds (SQLite). ToxValDB queries are also served from SQLite when the table is built.

---

## Project layout

```
- app.py # Main Streamlit app
- config.py # App and path settings
- requirements.txt
- .gitattributes # Git LFS tracking for DSS/*.csv, DSS/*.xlsx
- DSS/ # DSSTox local database (LFS-tracked)
 - README.md # Source, LFS instructions, update steps
 - cas_dtxsid_mapping.csv # CAS-DTXSID mapping built from the DSSTox Excel dumps (stored in Git, not LFS)
- COMPTOX_Public (Data Excel Files Folder)/ # ToxValDB Excel files (optional; LFS)
 - Data Excel Files/*.xlsx
- COMPTOX_Public (Data MySQL Dump File Folder)/ # README for the optional ToxValDB MySQL dump (the dump itself is not stored here)
- data/ # Built SQLite DB (after setup_chemical_db.py) plus bundled CAMEO NFPA
 - chemical_db.sqlite
 - cameo_nfpa.sqlite  # Slim CAMEO Chemicals NFPA 704 extract
- scripts/
 - setup_chemical_db.py # Build data/chemical_db.sqlite from DSS + COMPTOX
- utils/
 - chemical_db.py # SQLite DSSTox + ToxValDB (fast lookups)
 - cameo_lookup.py # CAMEO Chemicals NFPA 704 (local sqlite)
 - dsstox_local.py # DSSTox loader from DSS/ (CSV/Excel fallback)
 - cas_validator.py # CAS validation/normalization
 - pubchem_client.py # PubChem API wrapper
 - ghs_formatter.py # GHS H/P phrase formatting
 - smiles_drawer.py # 2D structure (smiles-drawer)
```

---

## Citation

If this tool contributes to your research, please cite:

- **Zenodo:** [DOI 10.5281/zenodo.19056294](https://doi.org/10.5281/zenodo.19056294)
- **Repository:** [quick-hazard-assessment-app](https://github.com/glsalierno/quick-hazard-assessment-app)

---

## License

MIT (see [LICENSE](LICENSE)).

