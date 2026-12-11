// Runtime bridge loaded directly by Bun; paired with bridge.d.ts so packages/coding-agent
// type-checking strictly checks OMP-native code without traversing vendor/'s upstream @/* aliases.
export * from "./core-api.ts";
