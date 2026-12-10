#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -f .env ]]; then source .env; fi
: "${PROJECT_ID:?Renseigner PROJECT_ID dans .env}"
: "${BUCKET:?Renseigner BUCKET dans .env}"
REGION=${REGION:-europe-west1}
IMAGE_VERSION=${IMAGE_VERSION:-2.2-debian12}
ACTION=${1:-}
WORKERS=${2:-2}
YEAR=${3:-2018}
FRACTION=${4:-0.1}
case "$ACTION" in prepare|run) ;; *) echo 'Usage: run_dataproc.sh {prepare|run} {2|4|6} {2018|2008} [0.1|1.0]'; exit 2;; esac
case "$WORKERS" in 2|4|6) ;; *) echo 'Indiquer 2, 4 ou 6 workers'; exit 2;; esac
case "$YEAR" in 2018|2008) ;; *) echo 'Indiquer 2018 ou 2008'; exit 2;; esac
case "$FRACTION" in 0.1|1.0) ;; *) echo 'Indiquer 0.1 ou 1.0'; exit 2;; esac

# Même matériel et mêmes ressources par worker pour les trois expériences.
# Avec le master, cela donne 12, 20 ou 28 vCPU (quota de 32).
RUN_ID="$(date -u +%Y%m%d-%H%M%S)-$$"
CLUSTER="pagerank-${WORKERS}w-${RUN_ID}"
BASE="gs://${BUCKET}"
COMMON=(--project="$PROJECT_ID" --region="$REGION")
EXTRA=()
if [[ -n ${ZONE:-} ]]; then EXTRA+=(--zone="$ZONE"); fi
if [[ -n ${SUBNET:-} ]]; then EXTRA+=(--subnet="$SUBNET"); fi
# Le cluster est supprimé même si un job échoue.
cleanup() {
    gcloud dataproc clusters delete "$CLUSTER" "${COMMON[@]}" --quiet || true
}
trap cleanup EXIT

gcloud dataproc clusters create "$CLUSTER" "${COMMON[@]}" "${EXTRA[@]}" \
    --image-version="$IMAGE_VERSION" --num-workers="$WORKERS" \
    --master-machine-type=n2-standard-4 --worker-machine-type=n2-standard-4 \
    --master-boot-disk-size=100GB --worker-boot-disk-size=100GB --max-idle=30m \
    --properties="spark:spark.dynamicAllocation.enabled=false,spark:spark.executor.instances=$WORKERS,spark:spark.executor.cores=3,spark:spark.executor.memory=8g"

PARQUET="$BASE/data/wiki_${YEAR}_parquet"
if [[ "$ACTION" == prepare ]]; then
    INPUT=${RAW_INPUT:-$BASE/data/enwiki.wikilink_graph.${YEAR}-03-01.csv.gz}
    gcloud dataproc jobs submit pyspark src/prepare_data.py --cluster="$CLUSTER" "${COMMON[@]}" -- \
        --input "$INPUT" --output "$PARQUET" --partitions 96
else
    SEED=67453
    if [[ "$YEAR" == 2008 ]]; then SEED=${SEED_PAGE_2008:-67453}; fi
    OUTPUT="$BASE/results/${YEAR}/${FRACTION}/${WORKERS}w/${RUN_ID}"
    gcloud dataproc jobs submit pyspark src/pagerank.py --cluster="$CLUSTER" "${COMMON[@]}" -- \
        --input "$PARQUET" --output "$OUTPUT" --checkpoint-dir "hdfs:///tmp/pagerank/$RUN_ID" \
        --partitions 96 --fraction "$FRACTION" --seed-page "$SEED"
    echo "Résultats : $OUTPUT"
fi
