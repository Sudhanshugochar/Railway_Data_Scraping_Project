# Indian Railway Data Engineering Project

Phase 0 scaffold — see `railway_data_pipeline_plan_v2.md` for the full plan.

## Folder structure

```
dags/           Airflow DAG files (raw_ingestion_dag.py goes here later)
scripts/        Source scripts (OGD downloader, NTES scraper, RapidAPI wrapper)
data/raw/       Local Parquet staging — ogd/, scrape/, api/ subfolders
sql/            Any curated schema DDL (mainly for local dev/testing)
```

## Phase 0 setup checklist

1. **Confirm your existing Airflow/Docker setup still runs cleanly**
   ```powershell
   docker ps
   docker compose up -d   # from wherever your existing airflow-docker-compose.yml lives
   ```
   Check the Airflow UI loads at `localhost:8080`. If you hit the CRLF/WSL2 issues from before, resolve those first — don't build new DAGs on a shaky base.

2. **Copy this project folder alongside your existing DAG projects**, then symlink or copy this `dags/` folder's contents into your Airflow `dags/` directory so it picks up new DAGs automatically.

3. **Set up secrets**
   ```powershell
   copy .env.example .env
   ```
   Then fill in `RAPIDAPI_KEY` and `FOUNDRY_TOKEN` in `.env`. Never commit `.env` — it's already in `.gitignore`.

4. **Install dependencies** (in your existing venv, or a new one for this project)
   ```powershell
   python -m pip install -r requirements.txt --break-system-packages
   ```
   (Skip `--break-system-packages` if you're inside a venv — that flag is only needed for system Python.)

5. **Confirm Foundry access**
   - Log into `emporifyxai.euw-3.palantirfoundry.co.uk`
   - Check whether your account has Data Connection access, SDK/API token generation, or both — this decides how Phase 3 (Foundry ingestion) gets built.

6. **Rotate the old Palantir token** you shared earlier in a previous chat, if you haven't already — do this regardless of this project.

## Next step
Once steps 1–5 above are confirmed working on your end, we move to Phase 1: writing `download_ogd.py`, the NTES scraper, and the RapidAPI wrapper.
