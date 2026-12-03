// Build the napi-rs binding with cargo and copy it next to the SDK as a .node file.
import { execFileSync } from 'node:child_process';
import { copyFileSync, mkdirSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const root = join(here, '..', '..', '..');
const profile = process.env.DEBUG_NATIVE ? 'debug' : 'release';
execFileSync('cargo', ['build', '-p', 'durable-node', ...(profile === 'release' ? ['--release'] : [])], {
  cwd: root,
  stdio: 'inherit',
});
const lib = { darwin: 'libdurable_node.dylib', linux: 'libdurable_node.so', win32: 'durable_node.dll' }[process.platform];
mkdirSync(join(here, '..', 'native'), { recursive: true });
copyFileSync(join(root, 'target', profile, lib), join(here, '..', 'native', 'durable_reducer.node'));
console.log(`native/durable_reducer.node (${profile})`);
