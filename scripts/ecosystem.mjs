import { spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync } from "node:fs";
import {
  copyFile,
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

// Use package exports exactly as a consuming application does. Keep local links out of the installation.
const demo = process.argv.includes("--demo");
const root = resolve(process.env.PULSAR_ECOSYSTEM_ROOT ?? "..");
const cwd = await mkdtemp(join(tmpdir(), "pulsar-ecosystem-"));
const modules = join(cwd, "node_modules");
const projects = ["debezium", "lakecheckpoints-typescript"];
if (!demo) {
  projects.push(
    "airbyte-typescript",
    "seatunnel-typescript",
    "arrow-typescript",
    "lakereplay-typescript",
    "kafka-platform",
    "asyncapi-typescript",
    "cloudevents-typescript",
  );
}
async function run(command, args) {
  const child = spawn(command, args, { cwd, stdio: "inherit" });
  const [code, signal] = await once(child, "exit");
  if (code !== 0) {
    throw new Error(command + " exited with " + (signal ?? code));
  }
}

try {
  await mkdir(modules);
  await symlink(resolve("."), join(modules, "pulsar-typescript"), "junction");
  for (const name of projects) {
    const packageName =
      {
        "lakecheckpoints-typescript": "lakecheckpoints",
        "lakereplay-typescript": "lakereplay",
      }[name] ?? name;
    const source = [
      join(root, name),
      resolve("node_modules", packageName),
    ].find((folder) => existsSync(join(folder, "dist/index.js")));
    if (!source) {
      throw new Error(
        "Build " +
          name +
          " under " +
          root +
          " or install " +
          packageName +
          " locally",
      );
    }
    const manifest = JSON.parse(
      await readFile(join(source, "package.json"), "utf8"),
    );
    if (manifest.name !== packageName) {
      throw new Error("Expected " + packageName + " at " + source);
    }
    await symlink(source, join(modules, manifest.name), "junction");
  }
  await copyFile("examples/checkpoints.mjs", join(cwd, "checkpoints.mjs"));
  if (!demo) {
    const files = await readdir("scripts/ecosystem");
    for (const file of files) {
      await copyFile(join("scripts/ecosystem", file), join(cwd, file));
    }
    await writeFile(
      join(cwd, "tsconfig.json"),
      JSON.stringify({
        compilerOptions: {
          strict: true,
          exactOptionalPropertyTypes: true,
          module: "NodeNext",
          target: "ES2023",
          types: ["node"],
          typeRoots: [resolve("node_modules/@types")],
          noEmit: true,
          skipLibCheck: true,
        },
        include: ["*.mts"],
      }),
    );
    await run(resolve("node_modules/.bin/tsc"), ["-p", cwd]);
    await run(process.execPath, [
      "--test",
      "--test-timeout=30000",
      ...files.filter((file) => file.endsWith(".test.mjs")),
    ]);
  }
  await run(process.execPath, ["checkpoints.mjs"]);
} finally {
  await rm(cwd, { recursive: true, force: true });
}
