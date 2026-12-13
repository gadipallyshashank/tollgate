# Existing MCP gateways, and where Tollgate fits

Research notes from December 2026, written before Tollgate was started. Star counts were collected from different sources on different dates, so check the live repos for current numbers.

## The main open-source MCP gateways

| Project | Language | Approx. stars | License | What it does best | What Tollgate takes from it |
|---|---|---|---|---|---|
| [agentgateway](https://github.com/agentgateway/agentgateway) (Linux Foundation) | Rust | ~5.4–5.9k | Apache-2.0 | One data plane for MCP, A2A and LLM traffic, with policies for auth, RBAC and rate limits | Split between data plane and control plane; a per-route policy model |
| [IBM ContextForge](https://github.com/IBM/mcp-context-forge) | Python | ~4.3–4.9k | Apache-2.0 | Federation: a registry that merges many MCP servers and REST/gRPC APIs into "virtual servers" | A tool registry; wrapping REST APIs as MCP tools |
| [Docker MCP Gateway](https://github.com/docker/mcp-gateway) | Go | ~1.6k | MIT | Runs each MCP server in its own sandboxed container, with secrets injection and network restrictions | Isolation and the security model |
| Microsoft MCP Gateway | Kubernetes | n/a | MIT | Session-aware routing for MCP servers on Kubernetes | Scaling and routing on Kubernetes |
| Obot | — | n/a | Apache-2.0 | Enterprise catalog, SSO and an admin UI | The governance and UX layer |
| Lasso, Arbitus/arbit, mcp-guard | mixed | smaller | mixed | Security: scanning tool descriptions for poisoning, enforcing policy before calls | Defenses against tool poisoning and rug pulls |

## What every gateway does

One endpoint in front of many MCP servers, authentication (OAuth 2.1 or JWT), per-tool allowlists (done by filtering the `tools/list` response), rate limits, audit logs and tracing. Tollgate builds these too.

## Gaps Tollgate targets

1. **Reliability.** Most gateways focus on security and governance. Few offer circuit breakers, failover across replica servers, retry budgets, or idempotency keys that stop a retried tool call from running twice. That gap matters more as tools take actions: one study found "action" tools grew from 27% to 65% of all MCP tools ([MCPShield](https://arxiv.org/html/2604.05969)).
2. **Pinning against rug pulls.** Microsoft recommends pinning tool definitions and alerting on drift ([Microsoft Security blog](https://techcommunity.microsoft.com/blog/microsoft-security-blog/the-state-of-mcp-security-in-2026/4531327)). Tollgate hashes each tool's schema and description when it is approved, and blocks the tool if the hash changes later.
3. **The stateless spec.** MCP revision 2026-07-28 removed sessions and the `initialize` handshake ([changelog](https://modelcontextprotocol.io/specification/2026-07-28/changelog)). Many gateways were built for the older, stateful revisions. A gateway built for the stateless revision can scale horizontally behind a plain load balancer.
4. **Published overhead numbers.** None of the comparison articles below report the latency a gateway adds. Tollgate will publish p50/p99 overhead, throughput and failover time, measured in this repo.

## Sources

[Geekflare](https://geekflare.com/open-source/mcp-gateway/) · [Metorial](https://metorial.com/comparisons/best-open-source-mcp-gateways) · [Maxim](https://www.getmaxim.ai/articles/best-open-source-agent-gateways-for-mcp-and-a2a-in-2026/) · [authsome](https://authsome.ai/blog/mcp-gateways-2026-compared) · [Composio: MCP gateway architecture](https://composio.dev/content/mcp-gateway-architecture) · [Red Hat: authentication and authorization for an MCP gateway](https://developers.redhat.com/articles/2025/12/12/advanced-authentication-authorization-mcp-gateway)
