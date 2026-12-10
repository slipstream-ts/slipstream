#!/usr/bin/env bash
# Official GitHub Actions deployment runner for electric-ts.
# Invoked by `action.yml` and `deploy/action.yml`.
#
# Security: Never enable `set -x` — inputs may carry DATABASE_URL,
# ELECTRIC_SECRET, API tokens, or SSH private keys.

set -euo pipefail

CLEANUP_PATHS=()
cleanup() {
  for p in "${CLEANUP_PATHS[@]:-}"; do
    if [[ -n "$p" && -e "$p" ]]; then
      rm -rf "$p"
    fi
  done
}
trap cleanup EXIT

log() {
  printf '⚡ [electric-ts] %s\n' "$*"
}

err() {
  printf '::error::[electric-ts] %s\n' "$*" >&2
  exit 1
}

write_output() {
  local key="$1"
  local val="$2"
  if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
    printf '%s=%s\n' "$key" "$val" >> "$GITHUB_OUTPUT"
  fi
}

to_lower() {
  printf '%s' "$1" | tr '[:upper:]' '[:lower:]'
}

TARGET="$(to_lower "${INPUT_TARGET:-}")"
RUNTIME="$(to_lower "${INPUT_RUNTIME:-node}")"
BUNDLE_MODE="$(to_lower "${INPUT_BUNDLE_MODE:-minimal}")"
ELECTRIC_VERSION="${INPUT_ELECTRIC_VERSION:-latest}"
DRY_RUN="$(to_lower "${INPUT_DRY_RUN:-false}")"
SKIP_HEALTHCHECK="$(to_lower "${INPUT_SKIP_HEALTHCHECK:-false}")"
HEALTHCHECK_RETRIES="${INPUT_HEALTHCHECK_RETRIES:-12}"
HEALTHCHECK_INTERVAL="${INPUT_HEALTHCHECK_INTERVAL:-5}"

case "$TARGET" in
  fly|railway|render|vps) ;;
  "") err "Missing required input 'target' (expected: fly, railway, render, or vps)." ;;
  *) err "Unsupported target '$TARGET' (expected: fly, railway, render, or vps)." ;;
esac

case "$RUNTIME" in
  node|bun) ;;
  *) err "Unsupported runtime '$RUNTIME' (expected: node or bun)." ;;
esac

case "$BUNDLE_MODE" in
  minimal|full) ;;
  *) err "Unsupported bundle-mode '$BUNDLE_MODE' (expected: minimal or full)." ;;
esac

if ! [[ "$HEALTHCHECK_RETRIES" =~ ^[0-9]+$ ]] || [[ "$HEALTHCHECK_RETRIES" -lt 1 ]]; then
  err "Invalid healthcheck-retries '$HEALTHCHECK_RETRIES' (expected positive integer)."
fi

if ! [[ "$HEALTHCHECK_INTERVAL" =~ ^[0-9]+$ ]]; then
  err "Invalid healthcheck-interval '$HEALTHCHECK_INTERVAL' (expected non-negative integer)."
fi

BASE_WORKSPACE="${GITHUB_WORKSPACE:-$(pwd)}"
RAW_WORKDIR="${INPUT_WORKING_DIRECTORY:-.}"
if [[ "$RAW_WORKDIR" = /* ]]; then
  WORKDIR="$RAW_WORKDIR"
else
  WORKDIR="${BASE_WORKSPACE}/${RAW_WORKDIR}"
fi
if [[ ! -d "$WORKDIR" ]]; then
  err "working-directory does not exist: $WORKDIR"
fi
WORKDIR="$(cd "$WORKDIR" && pwd)"

# Mask any non-empty secrets in GitHub Actions logs.
for secret_var in \
  INPUT_TOKEN \
  INPUT_DATABASE_URL \
  INPUT_ELECTRIC_SECRET \
  INPUT_FLY_API_TOKEN \
  INPUT_RAILWAY_TOKEN \
  INPUT_RENDER_API_KEY \
  INPUT_RENDER_DEPLOY_HOOK; do
  val="${!secret_var:-}"
  if [[ -n "$val" && -n "${GITHUB_ACTIONS:-}" ]]; then
    printf '::add-mask::%s\n' "$val"
  fi
done

# Detect whether WORKDIR is a direct clone/fork of the electric-ts engine repo itself.
IS_ENGINE_REPO="false"
if [[ -f "${WORKDIR}/src/cli.ts" && -f "${WORKDIR}/package.json" ]]; then
  if node -e '
    const fs = require("node:fs");
    const pkg = JSON.parse(fs.readFileSync(process.argv[1], "utf8"));
    process.exit(pkg.name === "electric-ts" ? 0 : 1);
  ' "${WORKDIR}/package.json" 2>/dev/null; then
    IS_ENGINE_REPO="true"
  fi
fi

# Discover optional electric.auth.{ts,mts,js,mjs} file.
RESOLVED_AUTH_FILE=""
if [[ -n "${INPUT_AUTH_FILE:-}" ]]; then
  if [[ "${INPUT_AUTH_FILE}" = /* ]]; then
    CANDIDATE_AUTH="${INPUT_AUTH_FILE}"
  else
    CANDIDATE_AUTH="${WORKDIR}/${INPUT_AUTH_FILE}"
  fi
  if [[ ! -f "$CANDIDATE_AUTH" ]]; then
    err "Configured auth-file not found: $CANDIDATE_AUTH"
  fi
  RESOLVED_AUTH_FILE="$(cd "$(dirname "$CANDIDATE_AUTH")" && pwd)/$(basename "$CANDIDATE_AUTH")"
else
  for name in electric.auth.ts electric.auth.mts electric.auth.js electric.auth.mjs; do
    if [[ -f "${WORKDIR}/${name}" ]]; then
      RESOLVED_AUTH_FILE="${WORKDIR}/${name}"
      break
    fi
  done
fi

if [[ -n "$RESOLVED_AUTH_FILE" ]]; then
  log "Detected auth module: ${RESOLVED_AUTH_FILE#"$WORKDIR"/}"
fi

# Stages a lean, single-purpose consumer bundle into $1 so monorepos (e.g. Next.js apps)
# deploy only `electric-ts` + `electric.auth.*` (+ its imported dependencies) rather than
# gigabytes of frontend assets.
STAGED_AUTH_ENV=""
stage_consumer_bundle() {
  local stage_dir="$1"

  STAGE_WORKDIR="$WORKDIR" \
  STAGE_OUT="$stage_dir" \
  STAGE_AUTH="$RESOLVED_AUTH_FILE" \
  STAGE_MODE="$BUNDLE_MODE" \
  STAGE_VERSION="$ELECTRIC_VERSION" \
  node - <<'NODE_EOF'
const fs = require("node:fs");
const path = require("node:path");
const { builtinModules } = require("node:module");

const workdir = fs.realpathSync(process.env.STAGE_WORKDIR);
const outDir = process.env.STAGE_OUT;
const authFile = process.env.STAGE_AUTH || "";
const mode = process.env.STAGE_MODE || "minimal";
const fallbackVersion = process.env.STAGE_VERSION || "latest";

const builtins = new Set([
  ...builtinModules,
  ...builtinModules.map((m) => `node:${m}`),
]);

let rootPkg = {};
const rootPkgPath = path.join(workdir, "package.json");
if (fs.existsSync(rootPkgPath)) {
  rootPkg = JSON.parse(fs.readFileSync(rootPkgPath, "utf8"));
}

const allKnownDeps = {
  ...(rootPkg.devDependencies || {}),
  ...(rootPkg.dependencies || {}),
};
const electricSpec = allKnownDeps["electric-ts"] || fallbackVersion;

const IMPORT_RE =
  /(?:from\s+|import\s*\(\s*|require\s*\(\s*|import\s+)["']([^"']+)["']/g;

function extractPackageName(spec) {
  if (spec.startsWith("@")) {
    const parts = spec.split("/");
    return parts.length >= 2 ? `${parts[0]}/${parts[1]}` : spec;
  }
  return spec.split("/")[0];
}

function resolveLocalImport(fromDir, spec) {
  const base = path.resolve(fromDir, spec);
  const candidates = [
    base,
    `${base}.ts`,
    `${base}.mts`,
    `${base}.js`,
    `${base}.mjs`,
    `${base}.json`,
    path.join(base, "index.ts"),
    path.join(base, "index.js"),
  ];
  for (const c of candidates) {
    if (fs.existsSync(c) && fs.statSync(c).isFile()) {
      return fs.realpathSync(c);
    }
  }
  return null;
}

const neededPackages = new Set(["electric-ts"]);
const localFilesToCopy = new Map(); // absSource -> relDest
let stagedAuthRel = "";

if (authFile) {
  const realAuth = fs.realpathSync(authFile);
  const insideWorkdir =
    realAuth === workdir || realAuth.startsWith(workdir + path.sep);
  stagedAuthRel = insideWorkdir
    ? path.relative(workdir, realAuth).split(path.sep).join("/")
    : path.basename(realAuth);

  const queue = [realAuth];
  const visited = new Set();

  while (queue.length > 0) {
    const current = queue.shift();
    if (visited.has(current)) continue;
    visited.add(current);

    const isInside =
      current === workdir || current.startsWith(workdir + path.sep);
    const rel = isInside
      ? path.relative(workdir, current)
      : path.basename(current);
    localFilesToCopy.set(current, rel);

    const src = fs.readFileSync(current, "utf8");
    for (const match of src.matchAll(IMPORT_RE)) {
      const spec = match[1].trim();
      if (!spec || builtins.has(spec)) continue;
      if (spec.startsWith(".") || spec.startsWith("/")) {
        const target = resolveLocalImport(path.dirname(current), spec);
        if (
          target &&
          (target === workdir || target.startsWith(workdir + path.sep))
        ) {
          queue.push(target);
        }
      } else {
        neededPackages.add(extractPackageName(spec));
      }
    }
  }
}

for (const [srcFile, relDest] of localFilesToCopy.entries()) {
  const destPath = path.join(outDir, relDest);
  fs.mkdirSync(path.dirname(destPath), { recursive: true });
  fs.copyFileSync(srcFile, destPath);
}

const dependencies = {};
if (mode === "full" && rootPkg.dependencies) {
  Object.assign(dependencies, rootPkg.dependencies);
  dependencies["electric-ts"] = electricSpec;
} else {
  for (const pkgName of neededPackages) {
    if (pkgName === "electric-ts") {
      dependencies["electric-ts"] = electricSpec;
    } else if (allKnownDeps[pkgName]) {
      dependencies[pkgName] = allKnownDeps[pkgName];
    } else {
      dependencies[pkgName] = "latest";
    }
  }
}

const stagedPkg = {
  name: rootPkg.name ? `${rootPkg.name}-electric-sync` : "electric-ts-sync",
  private: true,
  type: "module",
  engines: { node: ">=24.0.0" },
  scripts: {
    start: "electric-ts",
  },
  dependencies,
};

fs.writeFileSync(
  path.join(outDir, "package.json"),
  JSON.stringify(stagedPkg, null, 2) + "\n"
);

if (
  mode === "full" &&
  rootPkg.dependencies &&
  rootPkg.dependencies["electric-ts"] &&
  fs.existsSync(path.join(workdir, "package-lock.json"))
) {
  fs.copyFileSync(
    path.join(workdir, "package-lock.json"),
    path.join(outDir, "package-lock.json")
  );
}

const defaultNames = new Set([
  "electric.auth.ts",
  "electric.auth.mts",
  "electric.auth.js",
  "electric.auth.mjs",
]);
const metaPath = path.join(outDir, ".electric-stage-meta");
fs.writeFileSync(
  metaPath,
  stagedAuthRel && !defaultNames.has(stagedAuthRel) ? stagedAuthRel : ""
);
NODE_EOF

  if [[ -f "${stage_dir}/.electric-stage-meta" ]]; then
    STAGED_AUTH_ENV="$(cat "${stage_dir}/.electric-stage-meta")"
    rm -f "${stage_dir}/.electric-stage-meta"
  fi
}

ensure_flyctl() {
  if command -v flyctl >/dev/null 2>&1; then
    FLY_BIN="flyctl"
    return
  fi
  if command -v fly >/dev/null 2>&1; then
    FLY_BIN="fly"
    return
  fi
  if [[ "$DRY_RUN" == "true" ]]; then
    FLY_BIN="flyctl"
    return
  fi
  log "Installing flyctl..."
  local fly_install="${RUNNER_TEMP:-/tmp}/electric-flyctl"
  CLEANUP_PATHS+=("$fly_install")
  FLYCTL_INSTALL="$fly_install" sh -c "curl -fsSL https://fly.io/install.sh | sh" >/dev/null
  export PATH="${fly_install}/bin:${PATH}"
  FLY_BIN="${fly_install}/bin/flyctl"
}

RESOLVED_SERVICE_URL=""

deploy_fly() {
  local fly_token="${INPUT_FLY_API_TOKEN:-${INPUT_TOKEN:-${FLY_API_TOKEN:-}}}"
  if [[ -z "$fly_token" && "$DRY_RUN" != "true" ]]; then
    err "Fly.io deployment requires 'fly-api-token' (or 'token' / FLY_API_TOKEN)."
  fi

  local fly_app="${INPUT_FLY_APP:-electric-ts}"
  local fly_region="${INPUT_FLY_REGION:-iad}"
  local fly_memory="${INPUT_FLY_VM_MEMORY:-512mb}"
  local fly_vol_gb="${INPUT_FLY_VOLUME_SIZE:-3}"

  if ! [[ "$fly_app" =~ ^[a-z0-9][a-z0-9-]*$ ]]; then
    err "Invalid fly-app '$fly_app' (expected lowercase alphanumeric and hyphens)."
  fi
  if ! [[ "$fly_region" =~ ^[a-z]{3}$ ]]; then
    err "Invalid fly-region '$fly_region' (expected 3-letter Fly region code such as 'iad')."
  fi
  if ! [[ "$fly_memory" =~ ^[0-9]+(mb|gb)$ ]]; then
    err "Invalid fly-vm-memory '$fly_memory' (expected e.g. '512mb' or '1gb')."
  fi
  if ! [[ "$fly_vol_gb" =~ ^[0-9]+$ ]] || [[ "$fly_vol_gb" -lt 1 ]]; then
    err "Invalid fly-volume-size '$fly_vol_gb' (expected positive integer GB)."
  fi

  ensure_flyctl
  export FLY_API_TOKEN="$fly_token"

  local deploy_dir="$WORKDIR"
  local config_path=""

  if [[ -n "${INPUT_FLY_CONFIG:-}" ]]; then
    if [[ "${INPUT_FLY_CONFIG}" = /* ]]; then
      config_path="${INPUT_FLY_CONFIG}"
    else
      config_path="${WORKDIR}/${INPUT_FLY_CONFIG}"
    fi
    if [[ ! -f "$config_path" ]]; then
      err "fly-config file not found: $config_path"
    fi
  elif [[ -f "${WORKDIR}/fly.toml" ]]; then
    config_path="${WORKDIR}/fly.toml"
  else
    local stage_dir
    stage_dir="$(mktemp -d)"
    CLEANUP_PATHS+=("$stage_dir")
    stage_consumer_bundle "$stage_dir"
    deploy_dir="$stage_dir"
    config_path="${stage_dir}/fly.toml"

    local auth_env_line=""
    if [[ -n "$STAGED_AUTH_ENV" ]]; then
      auth_env_line="  ELECTRIC_AUTH = \"${STAGED_AUTH_ENV}\""$'\n'
    fi

    cat > "${stage_dir}/fly.toml" <<EOF
app = "${fly_app}"
primary_region = "${fly_region}"

[build]
  dockerfile = "Dockerfile"

[env]
  HOST = "0.0.0.0"
  PORT = "3000"
  ELECTRIC_STORAGE_DIR = "/data"
${auth_env_line}
[[mounts]]
  source = "electric_data"
  destination = "/data"
  initial_size = "${fly_vol_gb}gb"

[http_service]
  internal_port = 3000
  force_https = true
  auto_stop_machines = "off"
  auto_start_machines = true
  min_machines_running = 1

  [[http_service.checks]]
    interval = "15s"
    timeout = "5s"
    grace_period = "10s"
    method = "GET"
    path = "/v1/health"

[[vm]]
  size = "shared-cpu-1x"
  memory = "${fly_memory}"
EOF

    if [[ "$RUNTIME" == "bun" ]]; then
      cat > "${stage_dir}/Dockerfile" <<'EOF'
FROM oven/bun:1.4-slim
WORKDIR /app
COPY package*.json ./
RUN bun install --production
COPY . .
RUN mkdir -p /data && chmod 700 /data
ENV NODE_ENV=production \
    HOST=0.0.0.0 \
    PORT=3000 \
    ELECTRIC_STORAGE_DIR=/data
EXPOSE 3000
CMD ["bun", "./node_modules/electric-ts/bin/electric-ts.mjs"]
EOF
    else
      cat > "${stage_dir}/Dockerfile" <<'EOF'
FROM node:24-slim
WORKDIR /app
COPY package*.json ./
RUN npm install --omit=dev --no-audit --no-fund
COPY . .
RUN mkdir -p /data && chmod 700 /data
ENV NODE_ENV=production \
    HOST=0.0.0.0 \
    PORT=3000 \
    ELECTRIC_STORAGE_DIR=/data
EXPOSE 3000
CMD ["./node_modules/.bin/electric-ts"]
EOF
    fi
  fi

  RESOLVED_SERVICE_URL="https://${fly_app}.fly.dev"

  if [[ "$DRY_RUN" == "true" ]]; then
    log "[dry-run] Would deploy '${fly_app}' to Fly.io (--ha=false --strategy immediate) from ${deploy_dir}"
    if [[ -n "${ELECTRIC_DRY_RUN_OUT:-}" ]]; then
      mkdir -p "$ELECTRIC_DRY_RUN_OUT"
      cp -R "${deploy_dir}/." "$ELECTRIC_DRY_RUN_OUT/"
    fi
    return
  fi

  local secret_args=()
  if [[ -n "${INPUT_DATABASE_URL:-}" ]]; then
    secret_args+=("DATABASE_URL=${INPUT_DATABASE_URL}")
  fi
  if [[ -n "${INPUT_ELECTRIC_SECRET:-}" ]]; then
    secret_args+=("ELECTRIC_SECRET=${INPUT_ELECTRIC_SECRET}")
  fi
  if [[ "${#secret_args[@]}" -gt 0 ]]; then
    log "Staging updated secrets on Fly app '${fly_app}'..."
    "$FLY_BIN" secrets set --app "$fly_app" --stage "${secret_args[@]}" >/dev/null
  fi

  log "Deploying single-replica instance to Fly.io app '${fly_app}' (--ha=false)..."
  (
    cd "$deploy_dir"
    "$FLY_BIN" deploy \
      --config "$config_path" \
      --app "$fly_app" \
      --ha=false \
      --strategy immediate
  )
}

deploy_railway() {
  local rw_token="${INPUT_RAILWAY_TOKEN:-${INPUT_TOKEN:-${RAILWAY_TOKEN:-${RAILWAY_API_TOKEN:-}}}}"
  if [[ -z "$rw_token" && "$DRY_RUN" != "true" ]]; then
    err "Railway deployment requires 'railway-token' (or 'token' / RAILWAY_TOKEN)."
  fi

  export RAILWAY_TOKEN="$rw_token"

  local deploy_dir="$WORKDIR"
  if [[ ! -f "${WORKDIR}/railway.json" && ! -f "${WORKDIR}/railway.toml" && "$IS_ENGINE_REPO" != "true" ]]; then
    local stage_dir
    stage_dir="$(mktemp -d)"
    CLEANUP_PATHS+=("$stage_dir")
    stage_consumer_bundle "$stage_dir"
    deploy_dir="$stage_dir"

    local start_cmd="./node_modules/.bin/electric-ts"
    if [[ "$RUNTIME" == "bun" ]]; then
      start_cmd="bun ./node_modules/electric-ts/bin/electric-ts.mjs"
    fi
    if [[ -n "$STAGED_AUTH_ENV" ]]; then
      start_cmd="${start_cmd} --auth ${STAGED_AUTH_ENV}"
    fi

    START_CMD="$start_cmd" STAGE_JSON="${stage_dir}/railway.json" node -e '
      const fs = require("node:fs");
      const cfg = {
        $schema: "https://railway.com/railway.schema.json",
        deploy: {
          startCommand: process.env.START_CMD,
          healthcheckPath: "/v1/health",
          healthcheckTimeout: 30,
          numReplicas: 1,
          restartPolicyType: "ALWAYS",
        },
      };
      fs.writeFileSync(process.env.STAGE_JSON, JSON.stringify(cfg, null, 2) + "\n");
    '
  fi

  if [[ "$DRY_RUN" == "true" ]]; then
    log "[dry-run] Would deploy single-replica service to Railway from ${deploy_dir}"
    if [[ -n "${ELECTRIC_DRY_RUN_OUT:-}" ]]; then
      mkdir -p "$ELECTRIC_DRY_RUN_OUT"
      cp -R "${deploy_dir}/." "$ELECTRIC_DRY_RUN_OUT/"
    fi
    return
  fi

  local rw_cmd=(npx -y @railway/cli)
  if command -v railway >/dev/null 2>&1; then
    rw_cmd=(railway)
  fi

  local scope_args=()
  if [[ -n "${INPUT_RAILWAY_SERVICE:-}" ]]; then
    scope_args+=(--service "${INPUT_RAILWAY_SERVICE}")
  fi
  if [[ -n "${INPUT_RAILWAY_ENVIRONMENT:-}" ]]; then
    scope_args+=(--environment "${INPUT_RAILWAY_ENVIRONMENT}")
  fi

  local var_pairs=()
  if [[ -n "${INPUT_DATABASE_URL:-}" ]]; then
    var_pairs+=("DATABASE_URL=${INPUT_DATABASE_URL}")
  fi
  if [[ -n "${INPUT_ELECTRIC_SECRET:-}" ]]; then
    var_pairs+=("ELECTRIC_SECRET=${INPUT_ELECTRIC_SECRET}")
  fi
  if [[ "${#var_pairs[@]}" -gt 0 ]]; then
    log "Updating Railway service variables..."
    "${rw_cmd[@]}" variable set "${scope_args[@]}" "${var_pairs[@]}" >/dev/null
  fi

  log "Deploying single-replica service to Railway..."
  "${rw_cmd[@]}" up "$deploy_dir" --ci "${scope_args[@]}"
}

deploy_render() {
  local hook_url="${INPUT_RENDER_DEPLOY_HOOK:-}"
  local api_key="${INPUT_RENDER_API_KEY:-${INPUT_TOKEN:-${RENDER_API_KEY:-}}}"
  local service_id="${INPUT_RENDER_SERVICE_ID:-}"

  if [[ -z "$hook_url" && ( -z "$api_key" || -z "$service_id" ) ]]; then
    err "Render deployment requires either 'render-deploy-hook' OR both 'render-api-key' (or 'token') and 'render-service-id'."
  fi

  if [[ "$DRY_RUN" == "true" ]]; then
    log "[dry-run] Would trigger Render deployment"
    return
  fi

  if [[ -n "$hook_url" ]]; then
    log "Triggering Render deploy hook..."
    curl -fsSL -X POST "$hook_url" >/dev/null
    log "Render deploy hook triggered."
    return
  fi

  if ! [[ "$service_id" =~ ^srv-[a-zA-Z0-9]+$ ]]; then
    err "Invalid render-service-id '$service_id' (expected 'srv-...')."
  fi

  log "Triggering Render API deploy for service '${service_id}'..."
  local resp
  resp="$(curl -fsSL -X POST \
    -H "Authorization: Bearer ${api_key}" \
    -H "Accept: application/json" \
    -H "Content-Type: application/json" \
    "https://api.render.com/v1/services/${service_id}/deploys" \
    -d '{"clearCache":"do_not_clear"}')"

  local deploy_id
  deploy_id="$(RESP="$resp" node -e '
    const body = JSON.parse(process.env.RESP || "{}");
    const id = body.id || (body.deploy && body.deploy.id) || "";
    process.stdout.write(String(id));
  ')"

  if [[ -z "$deploy_id" ]]; then
    log "Render deploy triggered (no deploy ID returned to poll)."
    return
  fi

  log "Waiting for Render deploy '${deploy_id}' to go live..."
  local max_polls=60
  for ((i = 1; i <= max_polls; i++)); do
    local status_resp status
    status_resp="$(curl -fsSL \
      -H "Authorization: Bearer ${api_key}" \
      -H "Accept: application/json" \
      "https://api.render.com/v1/services/${service_id}/deploys/${deploy_id}")"
    status="$(RESP="$status_resp" node -e '
      const body = JSON.parse(process.env.RESP || "{}");
      process.stdout.write(String(body.status || (body.deploy && body.deploy.status) || ""));
    ')"
    case "$status" in
      live)
        log "Render deploy '${deploy_id}' is live."
        return
        ;;
      build_failed|update_failed|canceled|deactivated|pre_deploy_failed)
        err "Render deploy '${deploy_id}' failed with status '${status}'."
        ;;
    esac
    sleep "$HEALTHCHECK_INTERVAL"
  done
  err "Timed out waiting for Render deploy '${deploy_id}' to reach 'live' status."
}

deploy_vps() {
  local vps_host="${INPUT_VPS_HOST:-}"
  local vps_user="${INPUT_VPS_USER:-root}"
  local vps_port="${INPUT_VPS_PORT:-22}"
  local vps_dir="${INPUT_VPS_DIR:-/opt/electric-ts}"
  local service_name="${INPUT_VPS_SERVICE_NAME:-electric-ts}"
  local ssh_key="${INPUT_VPS_SSH_KEY:-${INPUT_TOKEN:-}}"

  if [[ -z "$vps_host" ]]; then
    err "VPS deployment requires 'vps-host'."
  fi
  if [[ -z "$ssh_key" && "$DRY_RUN" != "true" ]]; then
    err "VPS deployment requires 'vps-ssh-key' (or 'token')."
  fi
  if ! [[ "$vps_port" =~ ^[0-9]+$ ]]; then
    err "Invalid vps-port '$vps_port' (expected integer port)."
  fi
  if [[ "$vps_dir" != /* || "$vps_dir" == "/" ]]; then
    err "Invalid vps-dir '$vps_dir' (expected non-root absolute path such as '/opt/electric-ts')."
  fi
  if ! [[ "$service_name" =~ ^[a-zA-Z0-9._@-]+$ ]]; then
    err "Invalid vps-service-name '$service_name'."
  fi

  local stage_dir
  stage_dir="$(mktemp -d)"
  CLEANUP_PATHS+=("$stage_dir")

  local exec_start="/usr/bin/env node ${vps_dir}/node_modules/.bin/electric-ts"
  if [[ "$IS_ENGINE_REPO" == "true" ]]; then
    cp "${WORKDIR}/package.json" "${stage_dir}/package.json"
    cp -R "${WORKDIR}/src" "${stage_dir}/src"
    if [[ -n "$RESOLVED_AUTH_FILE" ]]; then
      cp "$RESOLVED_AUTH_FILE" "${stage_dir}/$(basename "$RESOLVED_AUTH_FILE")"
    fi
    exec_start="/usr/bin/env ${RUNTIME} ${vps_dir}/src/cli.ts"
  else
    stage_consumer_bundle "$stage_dir"
    if [[ "$RUNTIME" == "bun" ]]; then
      exec_start="/usr/bin/env bun ${vps_dir}/node_modules/electric-ts/bin/electric-ts.mjs"
    fi
    if [[ -n "$STAGED_AUTH_ENV" ]]; then
      exec_start="${exec_start} --auth ${vps_dir}/${STAGED_AUTH_ENV}"
    fi
  fi

  cat > "${stage_dir}/${service_name}.service" <<EOF
[Unit]
Description=electric-ts PostgreSQL Sync Service
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
UMask=0077
NoNewPrivileges=true
PrivateTmp=true
WorkingDirectory=${vps_dir}
Environment=NODE_ENV=production
Environment=HOST=0.0.0.0
Environment=PORT=3000
Environment=ELECTRIC_STORAGE_DIR=/var/lib/${service_name}
EnvironmentFile=-/etc/${service_name}.env
ExecStart=${exec_start}
Restart=always
RestartSec=2
LimitNOFILE=65535

[Install]
WantedBy=multi-user.target
EOF

  if [[ "$DRY_RUN" == "true" ]]; then
    log "[dry-run] Would deploy '${service_name}' via SSH to ${vps_user}@${vps_host}:${vps_dir}"
    if [[ -n "${ELECTRIC_DRY_RUN_OUT:-}" ]]; then
      mkdir -p "$ELECTRIC_DRY_RUN_OUT"
      cp -R "${stage_dir}/." "$ELECTRIC_DRY_RUN_OUT/"
    fi
    return
  fi

  local ssh_dir
  ssh_dir="$(mktemp -d)"
  chmod 700 "$ssh_dir"
  CLEANUP_PATHS+=("$ssh_dir")

  local key_file="${ssh_dir}/id_deploy"
  printf '%s\n' "$ssh_key" > "$key_file"
  chmod 600 "$key_file"

  local ssh_opts=(-i "$key_file" -p "$vps_port" -o BatchMode=yes)
  if [[ -n "${INPUT_VPS_KNOWN_HOSTS:-}" ]]; then
    local kh_file="${ssh_dir}/known_hosts"
    printf '%s\n' "${INPUT_VPS_KNOWN_HOSTS}" > "$kh_file"
    chmod 600 "$kh_file"
    ssh_opts+=(-o StrictHostKeyChecking=yes -o "UserKnownHostsFile=${kh_file}")
  else
    ssh_opts+=(-o StrictHostKeyChecking=accept-new)
  fi

  local archive="${ssh_dir}/bundle.tar.gz"
  tar -czf "$archive" -C "$stage_dir" .

  log "Uploading bundle to ${vps_user}@${vps_host}:${vps_dir}..."
  local sudo_prefix=""
  if [[ "$vps_user" != "root" ]]; then
    sudo_prefix="sudo -n "
  fi

  ssh "${ssh_opts[@]}" "${vps_user}@${vps_host}" \
    "${sudo_prefix}mkdir -p '${vps_dir}' '/var/lib/${service_name}' && ${sudo_prefix}chmod 700 '/var/lib/${service_name}'"

  cat "$archive" | ssh "${ssh_opts[@]}" "${vps_user}@${vps_host}" \
    "${sudo_prefix}tar -xzf - -C '${vps_dir}'"

  if [[ -n "${INPUT_DATABASE_URL:-}" || -n "${INPUT_ELECTRIC_SECRET:-}" ]]; then
    local env_tmp="${ssh_dir}/remote.env"
    : > "$env_tmp"
    chmod 600 "$env_tmp"
    local updated_keys=()
    if [[ -n "${INPUT_DATABASE_URL:-}" ]]; then
      VAL="${INPUT_DATABASE_URL}" node -e 'process.stdout.write("DATABASE_URL=" + JSON.stringify(process.env.VAL) + "\n")' >> "$env_tmp"
      updated_keys+=("DATABASE_URL")
    fi
    if [[ -n "${INPUT_ELECTRIC_SECRET:-}" ]]; then
      VAL="${INPUT_ELECTRIC_SECRET}" node -e 'process.stdout.write("ELECTRIC_SECRET=" + JSON.stringify(process.env.VAL) + "\n")' >> "$env_tmp"
      updated_keys+=("ELECTRIC_SECRET")
    fi
    local keys_pattern
    keys_pattern="$(IFS='|'; printf '%s' "${updated_keys[*]}")"
    cat "$env_tmp" | ssh "${ssh_opts[@]}" "${vps_user}@${vps_host}" \
      "${sudo_prefix}sh -ceu '
        umask 077
        env_file=\"/etc/${service_name}.env\"
        tmp_file=\"\${env_file}.tmp.\$\$\"
        if [ -f \"\$env_file\" ]; then
          grep -Ev \"^(${keys_pattern})=\" \"\$env_file\" > \"\$tmp_file\" || true
        else
          : > \"\$tmp_file\"
        fi
        cat >> \"\$tmp_file\"
        chmod 600 \"\$tmp_file\"
        mv \"\$tmp_file\" \"\$env_file\"
      '"
  fi

  local install_cmd="true"
  if [[ "$IS_ENGINE_REPO" != "true" ]]; then
    if [[ "$RUNTIME" == "bun" ]]; then
      install_cmd="cd '${vps_dir}' && ${sudo_prefix}bun install --production"
    else
      install_cmd="cd '${vps_dir}' && ${sudo_prefix}npm install --omit=dev --no-audit --no-fund"
    fi
  fi

  log "Installing dependencies and restarting systemd unit '${service_name}'..."
  ssh "${ssh_opts[@]}" "${vps_user}@${vps_host}" \
    "${install_cmd} && \
     ${sudo_prefix}mv '${vps_dir}/${service_name}.service' '/etc/systemd/system/${service_name}.service' && \
     ${sudo_prefix}systemctl daemon-reload && \
     (${sudo_prefix}systemctl enable '${service_name}' >/dev/null 2>&1 || true) && \
     ${sudo_prefix}systemctl restart '${service_name}' && \
     ${sudo_prefix}systemctl is-active --quiet '${service_name}'"
}

case "$TARGET" in
  fly) deploy_fly ;;
  railway) deploy_railway ;;
  render) deploy_render ;;
  vps) deploy_vps ;;
esac

write_output "deployed-target" "$TARGET"
if [[ -n "$RESOLVED_SERVICE_URL" ]]; then
  write_output "service-url" "$RESOLVED_SERVICE_URL"
fi

# Resolve healthcheck endpoint.
HC_URL="${INPUT_HEALTHCHECK_URL:-}"
if [[ -z "$HC_URL" && -n "$RESOLVED_SERVICE_URL" ]]; then
  HC_URL="${RESOLVED_SERVICE_URL}/v1/health"
fi

if [[ "$SKIP_HEALTHCHECK" == "true" || "$DRY_RUN" == "true" || -z "$HC_URL" ]]; then
  write_output "healthcheck-status" "skipped"
  log "Deployment complete (target=${TARGET})."
  exit 0
fi

# Normalize bare origin URLs (e.g. https://sync.example.com) to /v1/health.
HC_URL="$(RAW_URL="$HC_URL" node -e '
  const u = new URL(process.env.RAW_URL);
  if (u.pathname === "" || u.pathname === "/") {
    u.pathname = "/v1/health";
  }
  process.stdout.write(u.toString());
')"

log "Verifying healthcheck at ${HC_URL}..."
for ((attempt = 1; attempt <= HEALTHCHECK_RETRIES; attempt++)); do
  if curl -fsS --max-time 10 "$HC_URL" >/dev/null 2>&1; then
    log "Healthcheck passed (${HC_URL})."
    write_output "healthcheck-status" "passed"
    exit 0
  fi
  if [[ "$attempt" -lt "$HEALTHCHECK_RETRIES" ]]; then
    sleep "$HEALTHCHECK_INTERVAL"
  fi
done

err "Healthcheck failed after ${HEALTHCHECK_RETRIES} attempts: ${HC_URL}"
