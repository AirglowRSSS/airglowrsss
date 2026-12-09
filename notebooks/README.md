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
