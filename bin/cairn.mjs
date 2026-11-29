#!/usr/bin/env node
// A shebang wrapper, because tsc does not emit one. Everything real is in
// dist/cli/main.js so that it type-checks and tests like the rest of the code.
import { main } from "../dist/cli/main.js";

main(process.argv.slice(2))
  .then((code) => {
    process.exitCode = code;
  })
  .catch((error) => {
    process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
    process.exitCode = 1;
  });
