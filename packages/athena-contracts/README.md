# Athena Contracts

Generated TypeScript contracts consumed by the web and admin clients.

The source of truth is the Athena monolith's root `schemas/` directory. Run
`make generate-types` and `make check-types-fresh` in that monolith. Standalone product
distributions consume the generated contracts; generation and its registry are repository tooling.

The complete generated/handwritten ownership graph is maintained in the
[runtime contract registry](../../knowledge-base/current/architecture/runtime-contract-registry.md).
