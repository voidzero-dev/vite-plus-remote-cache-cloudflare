# Vite+ remote cache for Cloudflare

<!-- README.md, docs/README.md and docs/self-hosting.md hold this same block. Delete it from all three when a released Vite+ speaks protocol version 2. -->

> [!WARNING]
> This server speaks protocol version 2, and as of December 2026 no released Vite+ does (the latest is 1.11.1). `vp run` gets `400` for each request, runs its tasks and stores nothing in this cache. Keep a deployment that is in use at commit [`8cf6b7c`](https://github.com/voidzero-dev/vite-plus-remote-cache-cloudflare/tree/8cf6b7c66b18c5b7a23aa78f5f481a11ca442851), and don't run `pnpm operator upgrade` or `pnpm operator setup` for it from a newer checkout before a release speaks version 2.

This project is experimental and a work in progress. It is a remote cache server for `vp run`, built on Cloudflare Workers, D1 and R2. To deploy it, follow the [self-hosting guide](docs/self-hosting.md). The [reference](docs/README.md) describes the protocol, the limits and the operator commands.
