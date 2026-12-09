// Lets the bench scripts import the TypeScript sources directly: Node strips
// the types (>= 22.18), and this hook maps the sources' relative `./x.js`
// import specifiers to the `./x.ts` files next to them.
import { existsSync } from "node:fs";
import { registerHooks } from "node:module";
import { fileURLToPath } from "node:url";

if (!process.features.typescript || typeof registerHooks !== "function") {
  console.error(
    "The bench scripts import the TypeScript sources directly and need Node >= 22.18 " +
      "(type stripping and module.registerHooks)."
  );
  process.exit(1);
}

registerHooks({
  resolve(specifier, context, next) {
    if (
      specifier.startsWith(".") &&
      specifier.endsWith(".js") &&
      context.parentURL?.endsWith(".ts")
    ) {
      const ts = new URL(`${specifier.slice(0, -3)}.ts`, context.parentURL);
      if (existsSync(fileURLToPath(ts))) return next(ts.href, context);
    }
    return next(specifier, context);
  },
});
