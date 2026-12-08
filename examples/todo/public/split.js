// Split view: two independent clients in iframes, plus a pane that runs a few
// canned SQL statements on the server (see SQL_PRESETS in server.ts).

const theme = new URLSearchParams(location.search).get("theme");
const suffix = theme ? `&theme=${encodeURIComponent(theme)}` : "";

for (const [frame, name] of [["a", "Ada"], ["b", "Grace"]]) {
  const src = `/?embed=1&name=${name}${suffix}`;
  document.getElementById(`client-${frame}`).src = src;
  document.getElementById(`address-${frame}`).textContent = `${location.host}  ·  ${name}`;
}

const scrollback = document.getElementById("scrollback");
let prompt = "postgres=# ";

function line(className, text) {
  const span = document.createElement("span");
  span.className = className;
  span.textContent = text;
  return span;
}

function print(...nodes) {
  scrollback.querySelector(".tail")?.remove();
  scrollback.append(...nodes, "\n");
  const tail = document.createElement("span");
  tail.className = "tail";
  tail.append(line("prompt", prompt), line("cursor", ""));
  scrollback.append(tail);
  scrollback.scrollTop = scrollback.scrollHeight;
}

/** The command tag psql would print for this statement. */
function commandTag(sql, rowCount) {
  const verb = sql.trim().split(/\s+/)[0].toUpperCase();
  return verb === "INSERT" ? `INSERT 0 ${rowCount}` : `${verb} ${rowCount}`;
}

async function run(preset) {
  print(line("prompt", prompt), `${preset.sql};`);
  try {
    const res = await fetch(`/api/sql/${preset.id}`, { method: "POST" });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error ?? `Request failed (${res.status})`);
    print(line("result", commandTag(preset.sql, data.rowCount)));
  } catch (err) {
    print(line("error", `ERROR:  ${err.message}`));
  }
}

const { database, statements: presets } = await (await fetch("/api/sql")).json();
prompt = `${database}=# `;
const statements = document.getElementById("statements");
for (const preset of presets) {
  const button = document.createElement("button");
  button.type = "button";
  button.dataset.preset = preset.id;
  const label = document.createElement("b");
  label.textContent = preset.label;
  const code = document.createElement("code");
  code.textContent = preset.sql;
  button.append(label, code);
  button.addEventListener("click", () => run(preset));
  statements.append(button);
}
print(line("result", "-- connected to your Postgres. Pick a statement above."));
