#!/usr/bin/env bash
# make dossier : génère les PDF du dossier d'architecture (L1) et du post-mortem depuis docs/dossier/*.md.
# Seul prérequis : Docker (images minlag/mermaid-cli pour les schémas et Chromium, pandoc/core pour Markdown -> HTML).
#   1. diagrams/*.mmd -> img/*.png (Mermaid)   2. *.md -> *.html autonome (pandoc)   3. *.html -> *.pdf (Chromium)
set -euo pipefail
cd "$(dirname "$0")/../docs/dossier"
MERMAID=minlag/mermaid-cli:11.4.2
PANDOC=pandoc/core:3.5
USR="$(id -u):$(id -g)"
docker info >/dev/null 2>&1 || { echo "Docker ne répond pas : lancer Docker Desktop."; exit 1; }

echo "==> 1. Schémas Mermaid -> PNG"
for f in diagrams/*.mmd; do
  name=$(basename "$f" .mmd)
  docker run --rm -u "$USR" -e HOME=/tmp -v "$PWD:/data" "$MERMAID" \
    -i "$f" -o "img/$name.png" -c mermaid.json -b white -s 2 -w 1400 -q
  echo "    img/$name.png"
done

build() {  # build <source.md> <titre d'en-tête> [classe du body]  (dossier : page de garde cover.html + sommaire)
  local src=$1 title=$2 cls=${3:-}
  local base=${src%.md} extra=()
  # Annexe des retours personnels : intégrée seulement quand chaque membre a rempli sa partie
  if [[ $src == dossier_architecture.md ]] && ! grep -qF '*À remplir*' retours_personnels.md; then
    extra=(retours_personnels.md); echo "    + annexe retours_personnels.md"
  fi
  echo "==> 2. $src -> $base.html (pandoc)"
  local toc=(); [[ -z $cls ]] && toc=(--toc --toc-depth=2 --include-before-body cover.html)
  docker run --rm -u "$USR" -v "$PWD:/data" "$PANDOC" "$src" ${extra[@]+"${extra[@]}"} -o "$base.html" \
    --standalone --embed-resources --css style.css --metadata lang=fr ${toc[@]+"${toc[@]}"} \
    --metadata pagetitle="$title"
  [[ -n $cls ]] && sed -i.bak "s/<body>/<body class=\"$cls\">/" "$base.html" && rm -f "$base.html.bak"
  echo "==> 3. $base.html -> $base.pdf (Chromium)"
  docker run --rm -u "$USR" -e HOME=/tmp -e NODE_PATH=/home/mermaidcli/node_modules -v "$PWD:/data" -w /data \
    --entrypoint node "$MERMAID" print.js "$base.html" "$base.pdf" "$title"
}

build dossier_architecture.md "NeoRetail — Dossier d'architecture"
build postmortem.md "NeoRetail — Post-mortem" onepage
rm -f dossier_architecture.html postmortem.html
if command -v mdls >/dev/null; then
  for p in dossier_architecture.pdf postmortem.pdf; do
    echo "    $p : $(mdls -raw -name kMDItemNumberOfPages "$p" 2>/dev/null || echo '?') page(s)"
  done
fi
