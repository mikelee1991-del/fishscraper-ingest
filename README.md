# fishscraper-ingest

Public Marine Cadastre extract, dock-report scrape, and aisstream live ingest for [FishScraper](https://github.com/mikelee1991-del/FishScraper).

FishScraper stays **private**. This repo is **public** so those jobs spend public Actions minutes instead of the private-repo quota. Live ingest checks out FishScraper over SSH, rebuilds stops/map/Catch there, and pushes `main`. This repo does not deploy the Cloudflare Worker and does not store Worker tokens. A deploy-key push to FishScraper `main` starts that repo's own deploy workflow.

## Three repos

| Repo | Visibility | Owns |
|------|------------|------|
| [aisstream-collector](https://github.com/mikelee1991-del/aisstream-collector) | Public | Live aisstream.io websocket. Historical Release **`aisstream-live`** shards stay here and are still merged. |
| **fishscraper-ingest** (this repo) | Public | NOAA Marine Cadastre extract, the trailing dock-report scrape, and the aisstream live ingest job. |
| FishScraper | Private | Stops, map, Catch, registries, and new live **`aisstream-live`** shards. Ingest commits land on `main` here. Its deploy workflow publishes the Worker. |

The live socket stays on aisstream-collector. Do not move it here, and do not add `AISSTREAM_API_KEY`, `CLOUDFLARE_API_TOKEN`, or `CLOUDFLARE_ACCOUNT_ID` to this repo. Cadastre and socalfishreports.com are public HTTP. Ingest does not copy FishScraper source or data into this repo.

New `live-*.parquet` files and `status.json` are published to private FishScraper Release `aisstream-live`. About 414 earlier shards (2026-08-30 through 2026-12-23) remain on the public collector Release and must still be read. The merged `ais_daily` folder is discarded after each ingest run, so those live shards are the only stored copy of recent days. Ingest never deletes release assets.

## Releases

Private FishScraper (PR #93) downloads these assets and ignores a Cadastre archive with fewer than **3500** days, so a catch-up slice cannot replace 2015+ history.

| Tag | Asset | What it is |
|-----|--------|------------|
| `ais-daily-archive` | `ais_daily.tar.zst` | Fleet-filtered SoCal daily parquet. Packed with `--cadastre-only` and uploaded only when **≥3500** government day files remain. Unreadable days, aisstream rows, and any non-government source are refused. Legacy days with no `ais_source` column, or with no `ais_source` values, still pack. Live shards are never packed. |
| `fish-reports-latest` | `fish_reports_window.jsonl` | Every boat row from a **fresh** trailing scrape (the whole window, not a delta). The consumer replaces those calendar dates. |

Rows are limited to the SoCal bbox and the fleet allowlist (`deploy/accepted_names.json` unioned with the MMSI maps in `scripts/config.py`). Extract **refuses to run** if that allowlist is empty. This repo does not publish the national Cadastre.

## Schedules

| Workflow | Cron (UTC) | What it does |
|----------|------------|----------------|
| Cadastre AIS extract | `0 15 * * *` | Probe Cadastre, restore `data/processed/ais_daily` only from this repo's `ais-daily-archive` Release (`ais_daily.tar.zst`), extract up to **800** days with **6** workers and `--replace-aisstream`, timeout **360** minutes. Pack `--cadastre-only` and upload `ais-daily-archive` only at ≥3500 Cadastre days. Live shards and the merged ingest `ais_daily` folder are never uploaded. No Actions cache for that folder. |
| Dock fish-report window | `15 0,5,10,15,20 * * *` | Fresh scrape. **2** Pacific days, except the **15:xx UTC** run which uses **21** Pacific days. Uploads the whole window every time. If every requested date returns HTTP 403, the last good `fish_reports_window.jsonl` is left untouched and the upload is skipped while that asset is at most 36 hours old. |
| Aisstream live ingest | `45 0,5,10,15,20 * * *` and `30 6 * * *` | Check out FishScraper `main` with the deploy key, download private and legacy `aisstream-live` shards, merge them, pull this repo's Releases, rebuild when the archive or live shards change, push `main`. Timeout **120** minutes. Does not deploy the Worker from this repo. The job fails until `FISHSCRAPER_RELEASE_READ_TOKEN` exists. A missing private read token, an unreadable private or legacy release, or a partial download fails the job before rebuild or commit. A private release with zero `live-*.parquet` files yet is normal and continues with the legacy shards. |

All three workflows also have **workflow_dispatch**. Cadastre dispatch input `max_extract_days` defaults to 800. Fish-report dispatch input `days` overrides the 21/2 rule when set. Ingest dispatch inputs are `scrape_days` (default **2**, used only when `private_fish_scrape` is true), `private_fish_scrape` (default **false**), and `force_rebuild` (default **false**).

Cadastre cron is 15:00 UTC, before private `ais-watch` at 15:30 UTC. The dock cron is at :15, before aisstream live ingest at :45.

Ingest logs are public. The job prints fixed summaries, `changed=true` / `changed=false`, and on failure the step name, exit code, and for Python failures only the exception class and file:line. It does not print registries, vessel identifiers, spots, file contents, script stdout, exception messages, or tokens. After this workflow is green, disable the copy of the job on private FishScraper so both sides do not push `main`.

The legacy private `ais-daily-archive` Release is not readable from this job (the deploy key is git-over-SSH only). The public archive is the only `ais_daily` source. If that asset is missing or under **3500** days, the job warns and the 3500-day guard skips the map rebuild.

## Sync the fleet when boats change

On private FishScraper:

```bash
python3 scripts/export_accepted_names.py
```

Copy the export and any MMSI map edits into this repo:

```bash
cp ../FishScraper/deploy/aisstream/accepted_names.json deploy/accepted_names.json
```

Also update `scripts/config.py` when `MMSI_ALLOWLIST`, `MMSI_TO_REPORT_BOAT`, or `MMSI_DENYLIST` change. Extract **unions** the JSON with the config maps. Removing a boat from only one file leaves it in the extract. Copy the same JSON to `aisstream-collector/deploy/accepted_names.json` so the live socket tracks the same fleet.

`accepted_names.json` carries:

- `accepted_names` — normalized AIS name → report boat name
- `mmsi_allowlist` — MMSIs to keep
- `mmsi_to_report_boat` — MMSI → report boat name (JSON wins when both files name the same MMSI)

## One-time seed of `ais-daily-archive`

The default `GITHUB_TOKEN` cannot read private FishScraper Releases. The private tag `ais-daily-archive` (updated **2026-09-17**) is the fleet-filtered archive FishScraper already packs:

- asset `ais_daily.tar.zst`
- **425,820,488** bytes
- coverage **2015-01-01 → 2026-09-17**, **4122** days (≥3500)
- sha256 `dae89662ae4803670d38f0c25fd6e3da7df379defa847dd1201ffd54770fa259`

A cloud agent that can see FishScraper metadata still could not download that asset with this repo's credentials. Until Mike copies it, this repo's Cadastre job does not upload a narrow slice. It does not keep catch-up days in an Actions cache. Private watch/ingest keep using FishScraper's own Release until a public asset has ≥3500 days.

From a machine logged in as **mikelee1991-del** (read on FishScraper, write on this repo):

```bash
gh release download ais-daily-archive \
  -R mikelee1991-del/FishScraper \
  -p ais_daily.tar.zst \
  -D /tmp/ais-seed

shasum -a 256 /tmp/ais-seed/ais_daily.tar.zst
# dae89662ae4803670d38f0c25fd6e3da7df379defa847dd1201ffd54770fa259

python3 scripts/ais_daily_archive.py count --archive /tmp/ais-seed/ais_daily.tar.zst
# 4122

gh release create ais-daily-archive \
  /tmp/ais-seed/ais_daily.tar.zst \
  -R mikelee1991-del/fishscraper-ingest \
  --title "AIS daily parquet archive" \
  --notes "$(cat <<'EOF'
Fleet-filtered SoCal ais_daily parquet archive.
Seeded from private FishScraper tag ais-daily-archive (2026-09-17).
Coverage: 2015-01-01 → 2026-09-17, 4122 days.
Do not replace this asset with a slice under 3500 days.
EOF
)"
```

If the tag already exists, upload over it instead of creating it:

```bash
gh release upload ais-daily-archive /tmp/ais-seed/ais_daily.tar.zst \
  -R mikelee1991-del/fishscraper-ingest \
  --clobber
```

After the seed, the next Cadastre run unpacks those 4122 days, extracts only the missing or aisstream-only Cadastre days, and uploads again only if the tree is still ≥3500 days.

## One-time setup: private live-shard read token

Ingest reads new live shards from private FishScraper. The ingest job fails until `FISHSCRAPER_RELEASE_READ_TOKEN` exists.

Merge order:

1. FishScraper PR #117 first (already merged as `422e6e10cc2e11b303e1819cc10463df21ef0633`)
2. The secrets
3. This PR
4. aisstream-collector PR #8

Create a fine-grained personal access token limited to the FishScraper repository only, with repository permission Contents read-only, saved as Actions secret `FISHSCRAPER_RELEASE_READ_TOKEN` in this repo.

That token is passed only to the download step. It is not a deploy key and it cannot write Releases. The built-in `GITHUB_TOKEN` still reads the public legacy collector Release and this repo's `ais-daily-archive`. Do not print the token, and do not add Worker tokens or `AISSTREAM_API_KEY` here.

## Actions permissions

Cadastre and dock-report workflows request `contents: write` so they can publish Releases. Aisstream live ingest requests `contents: read` only. It pushes FishScraper with the deploy key, not `GITHUB_TOKEN`. Cadastre and ingest set `cache-mode: none` so those workflows cannot save or restore an Actions cache. `ais_daily` comes from the public Release. If a Release upload fails with a token permission error:

1. This repo → **Settings → Actions → General**
2. **Workflow permissions** → **Read and write permissions**
3. Save

Ingest needs the repo secret `FISHSCRAPER_DEPLOY_KEY` (a write deploy key on FishScraper, git-over-SSH only) and `FISHSCRAPER_RELEASE_READ_TOKEN` (see above). Do not print either secret, and do not add Worker tokens or `AISSTREAM_API_KEY` here. Enable Actions if GitHub asks on the first run.

## Local checks

```bash
python3 -m pip install -r requirements.txt
python3 scripts/test_pack_min_files.py
python3 scripts/test_fleet_allowlist.py
python3 scripts/test_fish_report_window.py
python3 scripts/test_fish_report_block.py
python3 scripts/test_plan_extract_backfill.py
python3 scripts/test_workflows.py
python3 scripts/test_fetch_live_shards.py
python3 scripts/test_public_archive_live_guard.py
```
