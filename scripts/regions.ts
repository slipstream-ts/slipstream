/**
 * Database location detection & provider region recommendation helpers
 * for `scripts/deploy.ts`.
 *
 * Placing `slipstream-ts` in the same region (or closest metro) as PostgreSQL
 * minimizes logical replication latency, snapshot round-trips, and egress fees.
 */

export type DeployTarget = "railway" | "fly" | "render" | "vps";

export type DbRegionId =
  | "us-east-va"
  | "us-east-oh"
  | "us-west-or"
  | "us-west-ca"
  | "eu-central"
  | "eu-west"
  | "ap-southeast"
  | "ap-northeast"
  | "ap-oceania"
  | "sa-east";

export interface DbRegionOption {
  id: DbRegionId;
  label: string;
  examples: string;
}

export interface ProviderRegionOption {
  code: string;
  label: string;
  /** Optional VPS provider datacenter equivalents (for target === "vps"). */
  vpsHints?: {
    hetzner?: string;
    digitalocean?: string;
    lightsail?: string;
  };
}

export interface DetectedDbLocation {
  dbRegion: DbRegionId | null;
  provider: string | null;
  rawRegion: string | null;
  hostname: string;
}

export interface RegionRecommendation {
  region: ProviderRegionOption;
  reason: string;
}

export const DB_REGIONS: readonly DbRegionOption[] = [
  {
    id: "us-east-va",
    label: "US East (Virginia / N. Virginia)",
    examples: "us-east-1, us-east4, eastus, virginia",
  },
  {
    id: "us-east-oh",
    label: "US East / Central (Ohio / Iowa / Chicago)",
    examples: "us-east-2, us-central1, centralus, ohio",
  },
  {
    id: "us-west-or",
    label: "US West (Oregon / Seattle)",
    examples: "us-west-2, us-west1, westus2, oregon",
  },
  {
    id: "us-west-ca",
    label: "US West (California / San Jose / LA)",
    examples: "us-west-1, us-west2, westus, california",
  },
  {
    id: "eu-central",
    label: "Europe Central (Frankfurt / Germany)",
    examples: "eu-central-1, europe-west3, germanywestcentral, frankfurt",
  },
  {
    id: "eu-west",
    label: "Europe West (Amsterdam / Dublin / London)",
    examples: "eu-west-1, eu-west-2, europe-west4, westeurope",
  },
  {
    id: "ap-southeast",
    label: "Asia Pacific (Singapore / Mumbai)",
    examples: "ap-southeast-1, asia-southeast1, southeastasia, singapore",
  },
  {
    id: "ap-northeast",
    label: "Asia Pacific (Tokyo / Seoul)",
    examples: "ap-northeast-1, asia-northeast1, japaneast, tokyo",
  },
  {
    id: "ap-oceania",
    label: "Oceania (Sydney / Melbourne)",
    examples: "ap-southeast-2, australia-southeast1, australiaeast, sydney",
  },
  {
    id: "sa-east",
    label: "South America (São Paulo)",
    examples: "sa-east-1, southamerica-east1, brazilsouth, sao-paulo",
  },
];

export const PROVIDER_REGIONS: Record<DeployTarget, readonly ProviderRegionOption[]> = {
  railway: [
    { code: "us-east4-eqdc4a", label: "US East (Virginia)" },
    { code: "us-west2", label: "US West (California)" },
    { code: "europe-west4-drams3a", label: "Europe West (Amsterdam)" },
    { code: "asia-southeast1-eqsg3a", label: "Southeast Asia (Singapore)" },
  ],
  fly: [
    { code: "iad", label: "Ashburn, Virginia (US East)" },
    { code: "ord", label: "Chicago, Illinois (US Central / Ohio)" },
    { code: "sea", label: "Seattle, Washington (US West / Oregon)" },
    { code: "sjc", label: "San Jose, California (US West)" },
    { code: "fra", label: "Frankfurt, Germany (Europe Central)" },
    { code: "ams", label: "Amsterdam, Netherlands (Europe West)" },
    { code: "lhr", label: "London, UK (Europe West)" },
    { code: "sin", label: "Singapore (Asia Pacific)" },
    { code: "nrt", label: "Tokyo, Japan (Asia Pacific)" },
    { code: "syd", label: "Sydney, Australia (Oceania)" },
    { code: "gru", label: "São Paulo, Brazil (South America)" },
  ],
  render: [
    { code: "virginia", label: "US East (Virginia)" },
    { code: "ohio", label: "US East (Ohio)" },
    { code: "oregon", label: "US West (Oregon)" },
    { code: "frankfurt", label: "Europe Central (Frankfurt)" },
    { code: "singapore", label: "Southeast Asia (Singapore)" },
  ],
  vps: [
    {
      code: "us-east",
      label: "US East (Virginia / New York)",
      vpsHints: {
        hetzner: "ash (Ashburn, VA)",
        digitalocean: "nyc1 / nyc3 (New York)",
        lightsail: "us-east-1 (Virginia)",
      },
    },
    {
      code: "us-central",
      label: "US Central (Ohio / Virginia)",
      vpsHints: {
        hetzner: "ash (Ashburn, VA)",
        digitalocean: "nyc3 / tor1",
        lightsail: "us-east-2 (Ohio)",
      },
    },
    {
      code: "us-west",
      label: "US West (Oregon / California)",
      vpsHints: {
        hetzner: "hil (Hillsboro, OR)",
        digitalocean: "sfo3 (San Francisco)",
        lightsail: "us-west-2 (Oregon)",
      },
    },
    {
      code: "eu-central",
      label: "Europe Central (Frankfurt / Falkenstein)",
      vpsHints: {
        hetzner: "fsn1 / nbg1 (Germany)",
        digitalocean: "fra1 (Frankfurt)",
        lightsail: "eu-central-1 (Frankfurt)",
      },
    },
    {
      code: "eu-west",
      label: "Europe West (Amsterdam / London / Dublin)",
      vpsHints: {
        hetzner: "fsn1 (Germany) or hel1 (Helsinki)",
        digitalocean: "ams3 (Amsterdam) / lon1 (London)",
        lightsail: "eu-west-1 (Dublin) / eu-west-2 (London)",
      },
    },
    {
      code: "ap-southeast",
      label: "Asia Pacific (Singapore)",
      vpsHints: {
        hetzner: "sin (Singapore)",
        digitalocean: "sgp1 (Singapore)",
        lightsail: "ap-southeast-1 (Singapore)",
      },
    },
    {
      code: "ap-northeast",
      label: "Asia Pacific (Tokyo)",
      vpsHints: {
        hetzner: "sin (Singapore)",
        digitalocean: "sgp1 (Singapore)",
        lightsail: "ap-northeast-1 (Tokyo)",
      },
    },
    {
      code: "ap-oceania",
      label: "Oceania (Sydney)",
      vpsHints: {
        hetzner: "sin (Singapore)",
        digitalocean: "syd1 (Sydney)",
        lightsail: "ap-southeast-2 (Sydney)",
      },
    },
    {
      code: "sa-east",
      label: "South America (São Paulo)",
      vpsHints: {
        hetzner: "ash (Ashburn, VA)",
        digitalocean: "nyc3 (New York)",
        lightsail: "us-east-1 (closest Lightsail)",
      },
    },
  ],
};

/**
 * Maps cloud region codes (AWS, GCP, Azure, Render, Fly, city names) to our canonical DbRegionId.
 */
const CLOUD_REGION_ALIASES: Record<string, DbRegionId> = {
  // Canonical IDs
  "us-east-va": "us-east-va",
  "us-east-oh": "us-east-oh",
  "us-west-or": "us-west-or",
  "us-west-ca": "us-west-ca",
  "eu-central": "eu-central",
  "eu-west": "eu-west",
  "ap-southeast": "ap-southeast",
  "ap-northeast": "ap-northeast",
  "ap-oceania": "ap-oceania",
  "sa-east": "sa-east",

  // AWS regions
  "us-east-1": "us-east-va",
  "us-east-2": "us-east-oh",
  "ca-central-1": "us-east-va",
  "ca-west-1": "us-west-or",
  "us-west-2": "us-west-or",
  "us-west-1": "us-west-ca",
  "eu-central-1": "eu-central",
  "eu-central-2": "eu-central",
  "eu-south-1": "eu-central",
  "eu-west-1": "eu-west",
  "eu-west-2": "eu-west",
  "eu-west-3": "eu-west",
  "eu-north-1": "eu-central",
  "ap-southeast-1": "ap-southeast",
  "ap-south-1": "ap-southeast",
  "ap-south-2": "ap-southeast",
  "ap-southeast-3": "ap-southeast",
  "ap-northeast-1": "ap-northeast",
  "ap-northeast-2": "ap-northeast",
  "ap-northeast-3": "ap-northeast",
  "ap-east-1": "ap-southeast",
  "ap-southeast-2": "ap-oceania",
  "ap-southeast-4": "ap-oceania",
  "sa-east-1": "sa-east",

  // GCP regions
  "us-east4": "us-east-va",
  "us-east1": "us-east-va",
  "northamerica-northeast1": "us-east-va",
  "us-central1": "us-east-oh",
  "us-east5": "us-east-oh",
  "us-west1": "us-west-or",
  "us-west2": "us-west-ca",
  "us-west3": "us-west-or",
  "us-west4": "us-west-ca",
  "europe-west3": "eu-central",
  "europe-west6": "eu-central",
  "europe-central2": "eu-central",
  "europe-west1": "eu-west",
  "europe-west2": "eu-west",
  "europe-west4": "eu-west",
  "europe-west9": "eu-west",
  "asia-southeast1": "ap-southeast",
  "asia-south1": "ap-southeast",
  "asia-northeast1": "ap-northeast",
  "asia-northeast2": "ap-northeast",
  "asia-northeast3": "ap-northeast",
  "australia-southeast1": "ap-oceania",
  "australia-southeast2": "ap-oceania",
  "southamerica-east1": "sa-east",

  // Azure regions (including Neon on Azure)
  eastus: "us-east-va",
  eastus2: "us-east-va",
  centralus: "us-east-oh",
  northcentralus: "us-east-oh",
  southcentralus: "us-east-oh",
  westus2: "us-west-or",
  westus: "us-west-ca",
  westus3: "us-west-ca",
  germanywestcentral: "eu-central",
  switzerlandnorth: "eu-central",
  westeurope: "eu-west",
  northeurope: "eu-west",
  uksouth: "eu-west",
  francecentral: "eu-west",
  southeastasia: "ap-southeast",
  centralindia: "ap-southeast",
  japaneast: "ap-northeast",
  koreacentral: "ap-northeast",
  australiaeast: "ap-oceania",
  brazilsouth: "sa-east",

  // Render / Fly / Railway / City names
  virginia: "us-east-va",
  ashburn: "us-east-va",
  iad: "us-east-va",
  "us-east4-eqdc4a": "us-east-va",
  ohio: "us-east-oh",
  chicago: "us-east-oh",
  ord: "us-east-oh",
  oregon: "us-west-or",
  seattle: "us-west-or",
  sea: "us-west-or",
  california: "us-west-ca",
  sanjose: "us-west-ca",
  "san-jose": "us-west-ca",
  sjc: "us-west-ca",
  lax: "us-west-ca",
  frankfurt: "eu-central",
  germany: "eu-central",
  fra: "eu-central",
  amsterdam: "eu-west",
  dublin: "eu-west",
  ireland: "eu-west",
  london: "eu-west",
  ams: "eu-west",
  lhr: "eu-west",
  cdg: "eu-west",
  "europe-west4-drams3a": "eu-west",
  singapore: "ap-southeast",
  sin: "ap-southeast",
  "asia-southeast1-eqsg3a": "ap-southeast",
  tokyo: "ap-northeast",
  seoul: "ap-northeast",
  nrt: "ap-northeast",
  sydney: "ap-oceania",
  syd: "ap-oceania",
  "sao-paulo": "sa-east",
  saopaulo: "sa-east",
  brazil: "sa-east",
  gru: "sa-east",
};

const RECOMMENDATIONS: Record<
  DeployTarget,
  Record<DbRegionId, { code: string; reason: string }>
> = {
  railway: {
    "us-east-va": { code: "us-east4-eqdc4a", reason: "Same metro (US East / Virginia)" },
    "us-east-oh": { code: "us-east4-eqdc4a", reason: "Closest Railway region to US Central/Ohio" },
    "us-west-or": { code: "us-west2", reason: "Closest Railway region to US West/Oregon" },
    "us-west-ca": { code: "us-west2", reason: "Same region (US West / California)" },
    "eu-central": { code: "europe-west4-drams3a", reason: "Closest Railway EU region (~7ms from Frankfurt)" },
    "eu-west": { code: "europe-west4-drams3a", reason: "Same region (Europe West / Amsterdam)" },
    "ap-southeast": { code: "asia-southeast1-eqsg3a", reason: "Same region (Singapore)" },
    "ap-northeast": { code: "asia-southeast1-eqsg3a", reason: "Closest Railway APAC region (Singapore)" },
    "ap-oceania": { code: "asia-southeast1-eqsg3a", reason: "Closest Railway APAC region (Singapore)" },
    "sa-east": { code: "us-east4-eqdc4a", reason: "Closest Railway region to South America" },
  },
  fly: {
    "us-east-va": { code: "iad", reason: "Same metro (Ashburn, Virginia)" },
    "us-east-oh": { code: "ord", reason: "Closest Fly metro to Ohio / US Central (Chicago)" },
    "us-west-or": { code: "sea", reason: "Closest Fly metro to Oregon (Seattle)" },
    "us-west-ca": { code: "sjc", reason: "Same region (San Jose, California)" },
    "eu-central": { code: "fra", reason: "Same metro (Frankfurt, Germany)" },
    "eu-west": { code: "ams", reason: "Same region (Amsterdam, Europe West)" },
    "ap-southeast": { code: "sin", reason: "Same metro (Singapore)" },
    "ap-northeast": { code: "nrt", reason: "Same metro (Tokyo)" },
    "ap-oceania": { code: "syd", reason: "Same metro (Sydney)" },
    "sa-east": { code: "gru", reason: "Same metro (São Paulo)" },
  },
  render: {
    "us-east-va": { code: "virginia", reason: "Same region (Virginia)" },
    "us-east-oh": { code: "ohio", reason: "Same region (Ohio)" },
    "us-west-or": { code: "oregon", reason: "Same region (Oregon)" },
    "us-west-ca": { code: "oregon", reason: "Closest Render region to California (Oregon)" },
    "eu-central": { code: "frankfurt", reason: "Same region (Frankfurt)" },
    "eu-west": { code: "frankfurt", reason: "Closest Render EU region (Frankfurt)" },
    "ap-southeast": { code: "singapore", reason: "Same region (Singapore)" },
    "ap-northeast": { code: "singapore", reason: "Closest Render APAC region (Singapore)" },
    "ap-oceania": { code: "singapore", reason: "Closest Render APAC region (Singapore)" },
    "sa-east": { code: "virginia", reason: "Closest Render region to South America (Virginia)" },
  },
  vps: {
    "us-east-va": { code: "us-east", reason: "Same metro (Virginia / US East)" },
    "us-east-oh": { code: "us-central", reason: "Same region (Ohio / US East-Central)" },
    "us-west-or": { code: "us-west", reason: "Same region (Oregon / US West)" },
    "us-west-ca": { code: "us-west", reason: "Same region (US West)" },
    "eu-central": { code: "eu-central", reason: "Same region (Frankfurt / Germany)" },
    "eu-west": { code: "eu-west", reason: "Same region (Europe West)" },
    "ap-southeast": { code: "ap-southeast", reason: "Same region (Singapore)" },
    "ap-northeast": { code: "ap-northeast", reason: "Same region (Tokyo)" },
    "ap-oceania": { code: "ap-oceania", reason: "Same region (Sydney)" },
    "sa-east": { code: "sa-east", reason: "Closest VPS locations to São Paulo" },
  },
};

/**
 * Resolve a cloud region string (e.g. "us-east-1", "eu-central-1", "virginia")
 * or menu index ("1"-"10") into a canonical DbRegionId.
 */
export function resolveDbRegionInput(input: string): DbRegionId | null {
  const trimmed = input.trim().toLowerCase();
  if (!trimmed) return null;

  // Menu index (1-based)
  if (/^\d+$/.test(trimmed)) {
    const idx = Number.parseInt(trimmed, 10) - 1;
    const opt = DB_REGIONS[idx];
    return opt ? opt.id : null;
  }

  const normalized = trimmed.replace(/[\s_]+/g, "-");
  return CLOUD_REGION_ALIASES[normalized] ?? CLOUD_REGION_ALIASES[trimmed] ?? null;
}

/**
 * Resolve a provider region selection (1-based menu index or region code) for a target.
 */
export function resolveProviderRegionInput(
  target: DeployTarget,
  input: string
): ProviderRegionOption | null {
  const trimmed = input.trim().toLowerCase();
  if (!trimmed) return null;

  const list = PROVIDER_REGIONS[target];
  if (/^\d+$/.test(trimmed)) {
    const idx = Number.parseInt(trimmed, 10) - 1;
    return list[idx] ?? null;
  }

  return list.find((r) => r.code.toLowerCase() === trimmed) ?? null;
}

/**
 * Recommend the closest provider region for a given database location.
 */
export function recommendProviderRegion(
  target: DeployTarget,
  dbRegion: DbRegionId
): RegionRecommendation {
  const rec = RECOMMENDATIONS[target][dbRegion];
  const option =
    PROVIDER_REGIONS[target].find((r) => r.code === rec.code) ??
    PROVIDER_REGIONS[target][0]!;
  return {
    region: option,
    reason: rec.reason,
  };
}

/**
 * Best-effort auto-detection of the PostgreSQL provider and region from DATABASE_URL.
 */
export function detectDbLocationFromUrl(databaseUrl: string): DetectedDbLocation | null {
  if (!databaseUrl.trim()) return null;

  let hostname: string;
  try {
    const parsed = new URL(databaseUrl.trim());
    hostname = parsed.hostname.toLowerCase();
  } catch {
    return null;
  }
  if (!hostname) return null;

  // 1. Neon: ep-xxx.us-east-2.aws.neon.tech or ep-xxx.eastus2.azure.neon.tech
  const neonMatch = hostname.match(/\.([a-z0-9-]+)\.(aws|azure)\.neon\.tech$/);
  if (neonMatch?.[1]) {
    const rawRegion = neonMatch[1];
    return {
      dbRegion: CLOUD_REGION_ALIASES[rawRegion] ?? null,
      provider: neonMatch[2] === "azure" ? "Neon (Azure)" : "Neon (AWS)",
      rawRegion,
      hostname,
    };
  }

  // 2. Supabase pooler: aws-0-us-east-1.pooler.supabase.com
  const supaPoolerMatch = hostname.match(
    /^aws-\d+-([a-z]{2}-[a-z]+-\d+)\.pooler\.supabase\.(?:com|co)$/
  );
  if (supaPoolerMatch?.[1]) {
    const rawRegion = supaPoolerMatch[1];
    return {
      dbRegion: CLOUD_REGION_ALIASES[rawRegion] ?? null,
      provider: "Supabase",
      rawRegion,
      hostname,
    };
  }
  if (hostname.endsWith(".supabase.co") || hostname.endsWith(".supabase.com")) {
    return { dbRegion: null, provider: "Supabase", rawRegion: null, hostname };
  }

  // 3. AWS RDS / Aurora: mydb.abc123.us-east-1.rds.amazonaws.com
  const rdsMatch = hostname.match(/\.([a-z]{2}-[a-z]+-\d+)\.rds\.amazonaws\.com$/);
  if (rdsMatch?.[1]) {
    const rawRegion = rdsMatch[1];
    return {
      dbRegion: CLOUD_REGION_ALIASES[rawRegion] ?? null,
      provider: "AWS RDS",
      rawRegion,
      hostname,
    };
  }

  // 4. Render Postgres: dpg-xxx-a.oregon-postgres.render.com
  const renderMatch = hostname.match(/\.([a-z-]+)-postgres\.render\.com$/);
  if (renderMatch?.[1]) {
    const rawRegion = renderMatch[1];
    return {
      dbRegion: CLOUD_REGION_ALIASES[rawRegion] ?? null,
      provider: "Render Postgres",
      rawRegion,
      hostname,
    };
  }

  // 5. Railway Postgres
  if (hostname.endsWith(".railway.internal") || hostname.endsWith(".proxy.rlwy.net")) {
    return {
      dbRegion: null,
      provider: hostname.endsWith(".railway.internal")
        ? "Railway Postgres (internal)"
        : "Railway Postgres",
      rawRegion: null,
      hostname,
    };
  }

  // 6. Fly.io Postgres
  if (hostname.endsWith(".flycast") || hostname.endsWith(".internal")) {
    return { dbRegion: null, provider: "Fly.io Postgres", rawRegion: null, hostname };
  }

  // 7. DigitalOcean Managed Postgres
  if (hostname.endsWith(".db.ondigitalocean.com")) {
    return {
      dbRegion: null,
      provider: "DigitalOcean Managed Postgres",
      rawRegion: null,
      hostname,
    };
  }

  // 8. Azure Database for PostgreSQL
  if (hostname.endsWith(".postgres.database.azure.com")) {
    return { dbRegion: null, provider: "Azure Postgres", rawRegion: null, hostname };
  }

  // 9. Generic fallback: look for any standard AWS/GCP region token embedded in the hostname
  const genericRegionMatch = hostname.match(
    /(?:^|\.)((?:us|eu|ap|sa|ca)-(?:east|west|central|north|south|northeast|southeast)-\d+)(?:\.|$)/
  );
  if (genericRegionMatch?.[1]) {
    const rawRegion = genericRegionMatch[1];
    return {
      dbRegion: CLOUD_REGION_ALIASES[rawRegion] ?? null,
      provider: null,
      rawRegion,
      hostname,
    };
  }

  return { dbRegion: null, provider: null, rawRegion: null, hostname };
}

/**
 * Update `primary_region` in `fly.toml`.
 */
export function updateFlyTomlRegion(content: string, region: string): string {
  if (/^primary_region\s*=\s*"[^"]*"/m.test(content)) {
    return content.replace(
      /^primary_region\s*=\s*"[^"]*"/m,
      `primary_region = "${region}"`
    );
  }
  if (/^app\s*=\s*"[^"]*"/m.test(content)) {
    return content.replace(
      /^(app\s*=\s*"[^"]*")/m,
      `$1\nprimary_region = "${region}"`
    );
  }
  return `primary_region = "${region}"\n${content}`;
}

/**
 * Update `deploy.multiRegionConfig` in `railway.json` for a single replica in `region`.
 */
export function updateRailwayJsonRegion(content: string, region: string): string {
  const parsed = JSON.parse(content) as Record<string, unknown>;
  const deploy =
    parsed.deploy && typeof parsed.deploy === "object"
      ? { ...(parsed.deploy as Record<string, unknown>) }
      : {};
  deploy.numReplicas = 1;
  deploy.multiRegionConfig = {
    [region]: {
      numReplicas: 1,
    },
  };
  parsed.deploy = deploy;
  return `${JSON.stringify(parsed, null, 2)}\n`;
}

/**
 * Update (or insert) `region:` under the web service in `render.yaml`.
 */
export function updateRenderYamlRegion(content: string, region: string): string {
  if (/^(\s*)region:\s*\S+/m.test(content)) {
    return content.replace(/^(\s*)region:\s*\S+/m, `$1region: ${region}`);
  }
  if (/^(\s*)runtime:\s*node\s*$/m.test(content)) {
    return content.replace(
      /^(\s*)runtime:\s*node\s*$/m,
      `$1runtime: node\n$1region: ${region}`
    );
  }
  return `${content.trimEnd()}\n    region: ${region}\n`;
}
