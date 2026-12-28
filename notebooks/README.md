# Testing `fpi-pipeline-fixes` on another machine

Nothing below writes to the S3 bucket: the notebook and the review script read it through
`airglow.s3_readonly` (put/delete/copy are refused) and cache downloads locally.

## 1. Set up (Ubuntu)

```bash
# with the branch on GitHub:
curl -fsSLO https://raw.githubusercontent.com/AirglowRSSS/airglowrsss/fpi-pipeline-fixes/scripts/setup_test_machine.sh
bash setup_test_machine.sh

# or from a git bundle copied from the dev machine:
git clone -b fpi-pipeline-fixes fpi-pipeline-fixes.bundle /tmp/aglow && \
  BUNDLE=$PWD/fpi-pipeline-fixes.bundle bash /tmp/aglow/scripts/setup_test_machine.sh
```

It installs Miniforge (if no conda), creates the env `airglow-fixes` with the pinned packages
(`scripts/test_machine_requirements.txt`), clones the branch to `~/airglow-test/airglowrsss`, runs
the unit tests, registers a Jupyter kernel and writes `~/airglow-test/activate.sh` (limits work to 32
cores; change with `MAX_CORES=…`). Re-running it updates the checkout.

Then copy the bucket credentials (`.env`, same as on the dev machine) to `~/airglow-test/airglowrsss/.env`.
`dev_files/PIPELINE_ISSUES.md` is not in git; copy it too if you want the issue notes.

## 2. Use

```bash
source ~/airglow-test/activate.sh

# laser calibration review (CSV + plots in ~/airglow-test/laser_review)
python scripts/review_laser_calibration.py --instrument minime12 --start 20250101 --end 20251231

# demo notebook
jupyter lab --no-browser --port 8888 notebooks/fpi_pipeline_fixes_demo.ipynb
#   laptop: ssh -N -L 8888:localhost:8888 <machine>, then open the printed URL
# or headless:
jupyter nbconvert --to notebook --execute --ExecutePreprocessor.timeout=-1 \
    --output demo_executed.ipynb notebooks/fpi_pipeline_fixes_demo.ipynb
```

The first notebook run downloads cloud files for 4 sites × 5 years (~4 GB), results npz for 4
instruments × 3 years (~3 GB) and raw images for 7 nights (~3 GB); expect an hour or two, mostly
downloads and the 28 no-laser fits. Later runs reuse `~/airglow-test/cache`.

## Refit comparison (v2.0 rollout)

`notebooks/refit_compare.ipynb` refits chosen nights **locally** with the same code as
`scripts/refit_fpi_nights.py --write` (no-laser nights and suspect-laser nights, with the laser
calibration history) and compares them with the archive: flags, temperatures, and the website
summary images side by side. Bucket access is read-only; outputs go to `~/airglow-test/refit_compare`.
Copy it before running (e.g. `cp notebooks/refit_compare.ipynb notebooks/my_refit.ipynb`) so
`git pull` does not conflict.

The script itself:

```bash
python scripts/refit_fpi_nights.py -i minime12 --start 20250701 --end 20251231            # list only (reads)
python scripts/refit_fpi_nights.py -i minime12 --dates 20251203 --local ~/airglow-test/refit  # refit locally
python scripts/refit_fpi_nights.py -i minime12 --start 20250801 --end 20250831 --write     # refit + upload, with backups
```

## v1 / v2 review (after a write)

`notebooks/v1_v2_review.ipynb` compares nights rewritten by `--write` (v2.0, `results/`) with the files
they replaced (`results_previous/v1/`), and steps through a night's raw images:

1. one night and line: T, LOS wind and brightness by direction, v1 and v2 side by side, the
   differences on the same images, fit health, summary images and the logs' flag lines;
2. a range of nights: nightly medians of rewritten nights among their neighbours (continuity);
3. raw images: laser images beside the night's laser fit (centre, etalon gap, alpha, intensity,
   chi2, counts), sky images beside the night's T, wind and brightness (needs `ipywidgets`);
4. the calibration history around a night (gates, breaks, overrides);
5. the nights the dry run marked for review.

Reads only; downloads are cached in `~/airglow-test/v1_v2_review` (raw images ~2 MB each, ~80 MB for a
night's laser images). Copy it before running (`cp notebooks/v1_v2_review.ipynb notebooks/my_review.ipynb`).
The plotting code is `src/airglow/refit_review.py`.
