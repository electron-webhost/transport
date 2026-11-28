// Offline companion to BENCH_FIREHOSE_SNAPSHOT_DIR. Follow every incoming non-weak edge,
// including V8's alternative route through the elements backing array.
import { readFileSync } from "node:fs";

interface HeapSnapshot {
  snapshot: {
    meta: {
      node_fields: string[];
      edge_fields: string[];
      node_types: [string[], ...unknown[]];
      edge_types: [string[], ...unknown[]];
    };
  };
  nodes: number[];
  edges: number[];
  strings: string[];
}

const [file, ...sizes] = process.argv.slice(2);
if (!file || !sizes.length || sizes.some((s) => !Number.isSafeInteger(Number(s)) || Number(s) < 1)) {
  throw new Error("usage: node src/heap-retainers.ts <peer.heapsnapshot> <backing-store-bytes> [...]");
}
const { snapshot, nodes, edges, strings }: HeapSnapshot = JSON.parse(readFileSync(file, "utf8"));
const meta = snapshot.meta;
const { node_fields: nf, edge_fields: ef } = meta;
function field(fields: string[], name: string) {
  const offset = fields.indexOf(name);
  if (offset < 0) throw new Error("Missing snapshot field " + name);
  return offset;
}
const nodeName = field(nf, "name"),
  nodeSize = field(nf, "self_size"),
  nodeType = field(nf, "type");
const edgeCount = field(nf, "edge_count"),
  edgeType = field(ef, "type"),
  edgeName = field(ef, "name_or_index"),
  target = field(ef, "to_node");
const nameOf = (offset: number) => strings[nodes[offset + nodeName]];
const stores = new Map<number, number[]>();
const parents = new Map<number, { from: number; label: string }[]>();
let edge = 0;
for (let node = 0; node < nodes.length; node += nf.length) {
  if (meta.node_types[0][nodes[node + nodeType]] === "native" && nameOf(node) === "system / JSArrayBufferData") {
    const bytes = nodes[node + nodeSize];
    const group = stores.get(bytes) ?? [];
    group.push(node);
    stores.set(bytes, group);
  }
  for (let end = edge + nodes[node + edgeCount] * ef.length; edge < end; edge += ef.length) {
    const kind = meta.edge_types[0][edges[edge + edgeType]];
    if (kind === "weak") continue;
    const destination = edges[edge + target];
    const entries = parents.get(destination) ?? [];
    const label = kind === "element" || kind === "hidden" ? "[index]" : strings[edges[edge + edgeName]];
    entries.push({ from: node, label: /^\d+$/.test(label) ? "[index]" : label });
    parents.set(destination, entries);
  }
}
const owners = new Set(["RateConsumer", "Histogram", "MessagePortSocket", "MessagePort"]);
function retainers(bytes: number) {
  const matches = stores.get(bytes) ?? [];
  let layer = new Set(matches);
  const layers: Record<string, number>[] = [];
  // Eight hops cover both the direct elements and backing-array routes to the FIFO.
  // Visiting a node once per layer counts shared owners once. Surface unresolved branches.
  for (let depth = 0; layer.size && depth < 8; depth++) {
    const counts: Record<string, number> = {};
    const next = new Set<number>();
    for (const node of layer)
      for (const { from, label } of parents.get(node) ?? []) {
        const owner = nameOf(from);
        const path = owner + " --" + label + "--> " + nameOf(node);
        counts[path] = (counts[path] ?? 0) + 1;
        if (!owners.has(owner)) next.add(from);
      }
    layers.push(counts);
    layer = next;
  }
  return { bytes, count: matches.length, total: bytes * matches.length, layers, unresolved: layer.size };
}
process.stdout.write(
  JSON.stringify(
    {
      file,
      backingStoresBySize: Object.fromEntries([...stores].map(([size, group]) => [size, group.length])),
      inspected: sizes.map((s) => retainers(Number(s))),
    },
    null,
    2,
  ) + "\n",
);
