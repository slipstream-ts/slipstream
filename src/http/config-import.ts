import { readFileSync } from "node:fs";
import nodeModule from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";
import { compileFunction } from "node:vm";

const PACKAGE_NAME = "slipstream-ts";
const COMMONJS_ARGUMENTS = ["exports", "require", "module", "__filename", "__dirname"];

function isOwnPackage(specifier: string): boolean {
  return specifier === PACKAGE_NAME || specifier.startsWith(`${PACKAGE_NAME}/`);
}

function isNotFound(error: unknown): boolean {
  const code = (error as { code?: unknown } | null)?.code;
  return code === "ERR_MODULE_NOT_FOUND" || code === "MODULE_NOT_FOUND";
}

/** Whether a file that Node.js would load as CommonJS only compiles as an ES module. */
function needsModuleFormat(url: string, typescript: boolean): boolean {
  let source: string;
  try {
    source = readFileSync(fileURLToPath(url), "utf8");
    if (typescript) source = nodeModule.stripTypeScriptTypes(source);
  } catch {
    // Let Node.js report a file that it cannot read or strip.
    return false;
  }
  try {
    compileFunction(source.replace(/^#!.*/, ""), COMMONJS_ARGUMENTS);
    return false;
  } catch {
    return true;
  }
}

/**
 * Imports the user's config file from a folder that may not be set up as a project.
 *
 * - `npx slipstream-ts` installs the package outside the user's folder, so an import of
 *   `slipstream-ts` that finds no local copy uses the copy that is running.
 * - `npm init` writes `"type": "commonjs"`, which turns off the detection of ES module
 *   syntax in Node.js. Files that only compile as ES modules are loaded as such.
 *
 * Both only change imports that would fail. Bun has no `registerHooks` and ignores `type`.
 */
export async function importConfigFile(
  filePath: string
): Promise<Record<string, unknown>> {
  const url = pathToFileURL(filePath).href;
  if (typeof nodeModule.registerHooks !== "function") {
    return (await import(url)) as Record<string, unknown>;
  }

  const hooks = nodeModule.registerHooks({
    resolve(specifier, context, nextResolve) {
      let resolved;
      try {
        resolved = nextResolve(specifier, context);
      } catch (error) {
        if (!isOwnPackage(specifier) || !isNotFound(error)) throw error;
        return nextResolve(specifier, { ...context, parentURL: import.meta.url });
      }

      const typescript = resolved.format === "commonjs-typescript";
      if (
        (typescript || resolved.format === "commonjs") &&
        // `require()` keeps the format that Node.js chose.
        context.conditions?.includes("import") &&
        resolved.url.startsWith("file:") &&
        !resolved.url.includes("/node_modules/") &&
        !/\.c[jt]s$/.test(new URL(resolved.url).pathname) &&
        needsModuleFormat(resolved.url, typescript)
      ) {
        return { ...resolved, format: typescript ? "module-typescript" : "module" };
      }
      return resolved;
    },
  });
  try {
    return (await import(url)) as Record<string, unknown>;
  } finally {
    hooks.deregister();
  }
}
