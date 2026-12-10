#!/usr/bin/env bash
# Installs or previews the BKK-Meteo-Analytics cron jobs for the current user.
# Usage:
#   ./scheduling/install_cron.sh            # Dry-run: prints generated crontab entries
#   ./scheduling/install_cron.sh --apply    # Installs/updates entries in user crontab
#   ./scheduling/install_cron.sh --remove   # Removes BKK-Meteo-Analytics entries from crontab

set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOG_DIR="${PROJECT_DIR}/logs"
mkdir -p "${LOG_DIR}"

if [[ -x "${PROJECT_DIR}/.venv/bin/python" ]]; then
    PYTHON_BIN="${PROJECT_DIR}/.venv/bin/python"
else
    PYTHON_BIN="$(command -v python3)"
fi

BEGIN_MARKER="# >>> BKK-METEO-ANALYTICS START >>>"
END_MARKER="# <<< BKK-METEO-ANALYTICS END <<<"

read -r -d '' CRON_BLOCK <<EOF || true
${BEGIN_MARKER}
# 10-minute BKK FUTAR real-time collection
*/10 * * * * cd "${PROJECT_DIR}" && "${PYTHON_BIN}" scripts/collect_data.py --mode futar >> "${LOG_DIR}/futar.log" 2>&1
# Hourly Open-Meteo weather collection + incremental ETL & DQ tests
5 * * * * cd "${PROJECT_DIR}" && "${PYTHON_BIN}" scripts/collect_data.py --mode weather --past-hours 1 >> "${LOG_DIR}/weather.log" 2>&1 && "${PYTHON_BIN}" scripts/run_etl_and_tests.py --skip-static >> "${LOG_DIR}/etl.log" 2>&1
# Daily delay prediction & anomaly detection
30 2 * * * cd "${PROJECT_DIR}" && "${PYTHON_BIN}" scripts/predict_delays.py >> "${LOG_DIR}/predict.log" 2>&1
# Weekly BKK GTFS static & KSH district refresh + SCD dimension sync
0 3 * * 0 cd "${PROJECT_DIR}" && "${PYTHON_BIN}" scripts/setup_static_data.py >> "${LOG_DIR}/gtfs_static.log" 2>&1 && "${PYTHON_BIN}" scripts/run_etl_and_tests.py >> "${LOG_DIR}/etl.log" 2>&1
${END_MARKER}
EOF

ACTION="${1:---dry-run}"

if [[ "${ACTION}" == "--dry-run" ]]; then
    echo "Generated cron entries (dry-run; pass --apply to install):"
    echo ""
    echo "${CRON_BLOCK}"
    exit 0
fi

EXISTING_CRON="$(crontab -l 2>/dev/null || true)"
CLEANED_CRON="$(printf '%s\n' "${EXISTING_CRON}" | awk -v b="${BEGIN_MARKER}" -v e="${END_MARKER}" '
    $0 == b { skip = 1; next }
    $0 == e { skip = 0; next }
    !skip { print }
')"

if [[ "${ACTION}" == "--remove" ]]; then
    printf '%s\n' "${CLEANED_CRON}" | crontab -
    echo "Removed BKK-Meteo-Analytics cron entries."
    exit 0
fi

if [[ "${ACTION}" == "--apply" ]]; then
    {
        [[ -n "${CLEANED_CRON}" ]] && printf '%s\n' "${CLEANED_CRON}"
        printf '%s\n' "${CRON_BLOCK}"
    } | crontab -
    echo "Installed BKK-Meteo-Analytics cron entries. Verify with: crontab -l"
    exit 0
fi

echo "Unknown option: ${ACTION} (use --dry-run, --apply, or --remove)" >&2
exit 1
