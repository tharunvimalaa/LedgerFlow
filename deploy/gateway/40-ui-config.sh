#!/bin/sh
# Writes /ui-config.json from LEDGERFLOW_DEMO_TENANTS (the same variable that seeds the API's demo tenants), so the
# console's tenant selector lists the tenants this stack was started with. Each id is validated against the API's own
# tenant pattern and anything else is dropped. The list only fills a drop-down: the API still decides what exists.
# Runs from the nginx image's /docker-entrypoint.d before nginx starts.
set -eu

raw="${LEDGERFLOW_DEMO_TENANTS-demo-a,demo-b}"
out=/usr/share/nginx/html/ui-config.json
items=""
for t in $(printf '%s' "$raw" | tr ',' ' '); do
  if printf '%s' "$t" | grep -Eq '^[a-z0-9][a-z0-9-]{0,62}$'; then
    items="${items:+$items,}\"$t\""
  else
    echo "ui-config: ignoring an invalid tenant id in LEDGERFLOW_DEMO_TENANTS" >&2
  fi
done
printf '{"demo_tenants":[%s]}\n' "$items" > "$out"
chmod 0644 "$out"
echo "ui-config: wrote $out"
