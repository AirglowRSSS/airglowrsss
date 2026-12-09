#!/usr/bin/env bash
# Set up a fresh Ubuntu machine to test the fpi-pipeline-fixes branch.
#
#   bash setup_test_machine.sh                     # clone the branch from GitHub
#   BUNDLE=/path/fpi-pipeline-fixes.bundle bash setup_test_machine.sh   # or from a git bundle
#
# What it does (nothing here writes to the S3 bucket):
#   1. installs git/build tools (apt, needs sudo) if missing
#   2. installs Miniforge in ~/miniforge3 if no conda/mamba is found
#   3. creates the conda env "airglow-fixes" (Python 3.12) with the pinned
#      packages in scripts/test_machine_requirements.txt and the repo in editable mode
#   4. clones the repo into $WORKDIR (default ~/airglow-test/airglowrsss) on fpi-pipeline-fixes
#   5. writes ~/airglow-test/activate.sh (env + 32-core limits)
#   6. runs the unit tests and registers a Jupyter kernel
#
# Afterwards copy your .env (bucket credentials) into the repo folder; see the
# message at the end. Re-running the script is safe: finished steps are skipped.
set -euo pipefail

BRANCH="${BRANCH:-fpi-pipeline-fixes}"
REPO_URL="${REPO_URL:-https://github.com/AirglowRSSS/airglowrsss.git}"
BASE="${BASE:-$HOME/airglow-test}"
WORKDIR="${WORKDIR:-$BASE/airglowrsss}"
ENV_NAME="${ENV_NAME:-airglow-fixes}"
MAX_CORES="${MAX_CORES:-32}"
BUNDLE="${BUNDLE:-}"

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
mkdir -p "$BASE"

# 1. system packages -------------------------------------------------------
say "System packages"
need=()
for p in git curl bzip2 build-essential; do
    dpkg -s "$p" >/dev/null 2>&1 || need+=("$p")
done
if ((${#need[@]})) && command -v sudo >/dev/null 2>&1; then
    sudo apt-get update && sudo apt-get install -y "${need[@]}"
elif ((${#need[@]})); then
    echo "WARNING: missing ${need[*]} and no sudo; continuing (install them if a later step fails)"
else
    echo "git, curl, bzip2, build-essential present"
fi

# 2. conda -----------------------------------------------------------------
say "Conda"
if [ -x "$HOME/miniforge3/bin/conda" ]; then
    CONDA="$HOME/miniforge3/bin/conda"
elif command -v conda >/dev/null 2>&1; then
    CONDA="$(command -v conda)"
else
    url="https://github.com/conda-forge/miniforge/releases/latest/download/Miniforge3-Linux-$(uname -m).sh"
    if command -v curl >/dev/null 2>&1; then curl -fsSL -o "$BASE/miniforge.sh" "$url"
    elif command -v wget >/dev/null 2>&1; then wget -q -O "$BASE/miniforge.sh" "$url"
    else python3 -c "import sys, urllib.request; urllib.request.urlretrieve(sys.argv[1], sys.argv[2])" "$url" "$BASE/miniforge.sh"; fi
    bash "$BASE/miniforge.sh" -b -p "$HOME/miniforge3"
    rm "$BASE/miniforge.sh"
    CONDA="$HOME/miniforge3/bin/conda"
fi
echo "using $CONDA"
# Do not inherit another conda installation's state
unset CONDA_PREFIX CONDA_DEFAULT_ENV CONDA_SHLVL CONDA_PROMPT_MODIFIER CONDA_EXE CONDA_PYTHON_EXE || true
CONDA_BASE="$("$CONDA" info --base)"

# 3. code ------------------------------------------------------------------
say "Repository ($BRANCH)"
if [ ! -d "$WORKDIR/.git" ]; then
    if [ -n "$BUNDLE" ]; then
        git clone -b "$BRANCH" "$BUNDLE" "$WORKDIR"
        git -C "$WORKDIR" remote set-url origin "$REPO_URL"
    else
        git clone "$REPO_URL" "$WORKDIR"
        if ! git -C "$WORKDIR" ls-remote --exit-code --heads origin "$BRANCH" >/dev/null; then
            echo "Branch $BRANCH is not on $REPO_URL yet. Push it from the dev machine" >&2
            echo "(git push -u origin $BRANCH) or re-run with BUNDLE=<file.bundle>." >&2
            exit 1
        fi
        git -C "$WORKDIR" checkout -b "$BRANCH" "origin/$BRANCH"
    fi
else
    echo "$WORKDIR exists; updating"
    if [ -n "$BUNDLE" ]; then
        git -C "$WORKDIR" fetch "$BUNDLE" "$BRANCH:refs/remotes/bundle/$BRANCH"
        git -C "$WORKDIR" checkout "$BRANCH" 2>/dev/null || git -C "$WORKDIR" checkout -b "$BRANCH" "bundle/$BRANCH"
        git -C "$WORKDIR" merge --ff-only "bundle/$BRANCH"
    else
        git -C "$WORKDIR" fetch origin "$BRANCH"
        git -C "$WORKDIR" checkout "$BRANCH"
        git -C "$WORKDIR" merge --ff-only "origin/$BRANCH"
    fi
fi
git -C "$WORKDIR" log --oneline -1

# 4. environment -----------------------------------------------------------
say "Conda env $ENV_NAME"
ENV_PREFIX="$CONDA_BASE/envs/$ENV_NAME"
if [ ! -x "$ENV_PREFIX/bin/python" ]; then
    # mahotas from conda-forge: prebuilt, so no C++ compiler is needed
    "$CONDA" create -y -p "$ENV_PREFIX" -c conda-forge python=3.12 mahotas=1.4.18
fi
PY="$ENV_PREFIX/bin/python"     # use the env's python directly (no 'conda activate' needed)
"$PY" -m pip install --upgrade pip
"$PY" -m pip install -r "$WORKDIR/scripts/test_machine_requirements.txt"
"$PY" -m pip install -e "$WORKDIR[dagster,dev]" -c "$WORKDIR/scripts/test_machine_requirements.txt"

# 5. activate helper -------------------------------------------------------
say "Activate helper"
cat > "$BASE/activate.sh" <<EOF
# source ~/airglow-test/activate.sh
export PATH="$ENV_PREFIX/bin:\$PATH"
cd "$WORKDIR"
# Use at most $MAX_CORES cores: one thread per process, $MAX_CORES worker processes.
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 NUMEXPR_NUM_THREADS=1
export AIRGLOW_DEMO_WORKERS=$MAX_CORES
export AIRGLOW_DEMO_CACHE="$BASE/cache"
export MPLBACKEND=Agg
EOF
mkdir -p "$BASE/cache"
echo "wrote $BASE/activate.sh"

# 6. tests and kernel ------------------------------------------------------
say "Unit tests"
(cd "$WORKDIR" && OMP_NUM_THREADS=1 "$PY" -m pytest -q -p no:warnings tests/test_*.py) \
    || echo "!! some tests failed: see above"

say "Jupyter kernel"
"$PY" -m ipykernel install --user --name "$ENV_NAME" --display-name "Python ($ENV_NAME)"

say "Done"
cat <<EOF
Next steps
  1. Copy your bucket credentials (the same .env as the dev machine) to:
         $WORKDIR/.env
     e.g. from your laptop:  scp <dev-machine>:/work/airglowrsss/.env <this-machine>:$WORKDIR/.env
     The demo notebook and review script only READ the bucket (their S3 client
     refuses put/delete/copy).
  2. source $BASE/activate.sh
  3. Laser calibration review (read-only, writes CSV/PNG under ~/airglow-test/laser_review):
         python scripts/review_laser_calibration.py --instrument minime12 --start 20250101 --end 20251231
  4. Demo notebook:
         jupyter lab --no-browser --port 8888 notebooks/fpi_pipeline_fixes_demo.ipynb
     From your laptop:  ssh -N -L 8888:localhost:8888 <this-machine>   then open the printed URL.
     Or run it headless:
         jupyter nbconvert --to notebook --execute --ExecutePreprocessor.timeout=-1 \\
             --output demo_executed.ipynb notebooks/fpi_pipeline_fixes_demo.ipynb
EOF
