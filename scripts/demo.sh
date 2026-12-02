#!/usr/bin/env bash
# make demo : installe et lance TOUTE la plateforme NeoRetail en une commande, étape par étape, chronométrée.
#   prérequis -> make up -> attente des services -> load-history -> fin du rejeu clickstream -> backfill (7 jours)
#   -> train -> predict -> bi-setup -> e2e-check, puis tableau des durées (reports/demo_timings.md).
# Idempotent : relançable après un échec (chaque étape l'est). Pour repartir de zéro : make clean && make demo.
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE=(docker compose --profile streaming --profile bi --profile obs)
PACK_DIR=data/pack/neoretail_bigdata_pack
TOTAL_EVENTS=1000000
STEPS=()
T0=$(date +%s)

say()  { printf '\n\033[1;36m==> %s\033[0m\n' "$*"; }
fail() { printf '\n\033[1;31mÉCHEC : %s\033[0m\n' "$*" >&2; exit 1; }
fmt()  { printf '%dm%02ds' $(($1 / 60)) $(($1 % 60)); }

step() {  # step "libellé" commande... : exécute et chronomètre
  local label=$1; shift
  say "$label"
  local t=$(date +%s)
  "$@" || fail "$label (voir les messages ci-dessus ; l'étape est rejouable : make demo)"
  local d=$(( $(date +%s) - t ))
  STEPS+=("$label|$d")
  printf '\033[32m    ok en %s\033[0m\n' "$(fmt $d)"
}

check_prereqs() {
  docker info >/dev/null 2>&1 || { echo "Docker ne répond pas : lancer Docker Desktop."; return 1; }
  local mem; mem=$(docker info --format '{{.MemTotal}}')
  if (( mem < 9000000000 )); then
    echo "ATTENTION : Docker n'a que $((mem / 1000000000)) Go de RAM (10 Go recommandés : Docker Desktop > Settings > Resources)."
  fi
  [[ -f .env ]] || { cp .env.sample .env; echo ".env créé depuis .env.sample (changer les mots de passe hors démo)."; }
  if [[ ! -d $PACK_DIR ]]; then
    local zip="${PACK_ZIP:-$HOME/Downloads/neoretail bigdata pack M2-20261202.zip}"
    [[ -f $zip ]] || { echo "Pack absent : mettre le zip du prof dans ~/Downloads (ou PACK_ZIP=...) puis relancer."; return 1; }
    mkdir -p data/pack && unzip -q -o "$zip" -d data/pack
  fi
  ls "$PACK_DIR"/raw "$PACK_DIR"/stream >/dev/null
  echo "Docker OK ($((mem / 1000000000)) Go), .env OK, pack OK ($PACK_DIR)"
}

wait_services() {
  local i
  for i in $(seq 1 90); do  # bucket MinIO créé (minio-init terminé) + Airflow prêt avec ses DAG
    if [[ $("${COMPOSE[@]}" ps -a minio-init --format '{{.State}} {{.ExitCode}}' 2>/dev/null) == "exited 0" ]] \
      && "${COMPOSE[@]}" exec -T airflow-scheduler airflow dags list 2>/dev/null | grep -q neoretail_batch_daily; then
      echo "MinIO (bucket) et Airflow (DAG chargés) prêts"; return 0
    fi
    sleep 5
  done
  echo "Services pas prêts après 7 min 30 : make ps / docker compose logs --tail 50 <service>"; return 1
}

wait_replay() {  # le rejeu du clickstream du pack (1 M évts) doit être fini avant le batch (funnel web complet)
  local i last="" n
  for i in $(seq 1 360); do
    if "${COMPOSE[@]}" logs --tail 5 producer 2>/dev/null | grep -qE "Fin du rejeu|Rejeu déjà terminé" \
       && curl -sf localhost:8000/metrics | grep -q '^clickstream_consumer_lag 0.0'; then
      echo "Rejeu terminé, lag du consumer = 0"; return 0
    fi
    n=$("${COMPOSE[@]}" logs --tail 1 producer 2>/dev/null | grep -oE '^[^|]*\| [0-9]+ événements envoyés' | grep -oE '[0-9]+ év' || true)
    [[ -n $n && $n != "$last" ]] && { echo "    rejeu : ${n%% *} / $TOTAL_EVENTS"; last=$n; }
    sleep 10
  done
  echo "Rejeu non terminé après 1 h (REPLAY_RATE trop bas ? valeur conseillée : 2000)"; return 1
}

summary() {
  local total=$(( $(date +%s) - T0 )) s
  mkdir -p reports
  {
    echo "# make demo — durées ($(date '+%Y-%m-%d %H:%M'))"
    echo
    echo "| Étape | Durée |"
    echo "|---|---|"
    for s in "${STEPS[@]}"; do echo "| ${s%%|*} | $(fmt "${s##*|}") |"; done
    echo "| **Total** | **$(fmt $total)** |"
  } > reports/demo_timings.md
  say "Terminé en $(fmt $total) — durées dans reports/demo_timings.md"
  cat reports/demo_timings.md
  cat <<'EOF'

Accès (identifiants de démo, cf. README) :
  Metabase  http://localhost:3000   admin@neoretail.local / NeoRetail-BI-2026  (URL du dashboard ci-dessus)
  Grafana   http://localhost:3001   admin / admin       (accueil = SLO & alerting)
  Airflow   http://localhost:8080   admin / admin
  Docs      http://localhost:8082   (lineage dbt, data docs, dictionnaire, runbook)
  MLflow    http://localhost:5050   | Redpanda http://localhost:8088 | MinIO http://localhost:9001
EOF
}

# Mac : empêche la mise en veille pendant la démo (sinon Docker gèle et le backfill se fige)
if [[ $(uname) == Darwin && -z ${DEMO_CAFFEINATED:-} ]] && command -v caffeinate >/dev/null; then
  export DEMO_CAFFEINATED=1
  exec caffeinate -i "$0" "$@"
fi

step "1. Prérequis (Docker, .env, pack du prof)" check_prereqs
step "2. Construction et démarrage des 16 services (make up)" make up
step "3. Attente des services (bucket MinIO, Airflow)" wait_services
step "4. Chargement historique du pack -> Bronze (make load-history)" make load-history
step "5. Rejeu du clickstream via Kafka (1 M évts) jusqu'au lag 0" wait_replay
step "6. Batch quotidien 2026-08-25..31 : dbt, qualité, publication (make backfill)" make backfill
step "7. Entraînement du forecast + MLflow (make train)" make train
step "8. Inférence batch J+1..J+7 (make predict)" make predict
step "9. Dashboard Metabase (make bi-setup)" make bi-setup
step "10. Vérification de bout en bout (make e2e-check)" make e2e-check
summary
