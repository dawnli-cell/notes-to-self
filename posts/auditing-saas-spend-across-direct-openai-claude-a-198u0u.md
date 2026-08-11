# Auditing SaaS Spend Across Direct OpenAI, Claude API, and OpenRouter

Short answer: a SaaS team comparing OpenRouter, direct OpenAI, and the Claude API should choose on cost per accepted result, then use a unified key and fallback layer only when faster model substitution outweighs the chance that a direct provider has the lower token price.

This architecture decision records a boundary, not a permanent vendor winner. Put model access behind one internal port; count tokens before eligible calls; attach a caller-generated operation ID; and preserve the selected model, attempt number, outcome, and provider request identifier for reconciliation. Static price tables age quickly. The ledger should not.

## Decision, invariants, and failure boundaries

The application owns the logical operation. The adapter owns provider authentication, catalog discovery, bounded retry, and routing. Feature code must not know which upstream completed a request, but the audit record must know exactly which upstream and model did. This division permits a controlled substitution without erasing the evidence needed to explain a bill or reproduce a decision.

Four invariants govern the boundary. One business operation receives one durable operation ID before network I/O. Each network attempt is recorded separately under that ID. A fallback cannot silently weaken the response contract or change an approved data-processing region. Finally, token cost is evaluated only for responses that satisfy the feature's acceptance criteria; an inexpensive unusable answer has no economic advantage.

Exactly once is an objective, not an HTTP feature.

For chat generation, a transport timeout leaves the outcome ambiguous. Blindly replaying a POST can duplicate an upstream action, so the application should first consult its own durable result record and should use a provider-supported idempotency mechanism when one is documented. HTTP semantics distinguish idempotent methods from non-idempotent ones; a retry policy has to respect that distinction rather than turn every failure into another write. A `429` is different: it is an explicit rate-limit response, so the adapter can honor `Retry-After`, apply bounded exponential backoff when the header is absent, and record every attempt.

Compliance is another hard boundary. Prompts and responses may contain personal or financial information in US or EU workloads. An audit trail therefore needs access control, data minimization, a defined retention period, and a recorded approval path for model changes. Routing convenience does not establish that a model or region is permitted for a regulated decision, and no fallback should cross that line automatically.

## How should a SaaS app compare OpenRouter, OpenAI, Claude API token cost, and fallback?

Start with a production-shaped replay set divided by feature: short classification, long summarization, structured extraction, and any other prompt pattern the product actually sends. For every candidate, capture input and output tokens, validation outcome, logical operation ID, attempts, selected model, and reported cost when the upstream supplies it. Compare cost only inside the passing set. The input-to-output ratio can differ sharply by feature, which is why a single advertised token rate cannot answer which option is cheapest for the application.

I'm not sure which provider will be least expensive for an unseen prompt distribution, and neither a routing diagram nor a vendor label resolves that uncertainty. A frozen replay set, live catalog inspection, and current estimates do. Direct provider pricing can beat an aggregator for some models; a unified runtime can still lower integration cost and shorten the cycle for testing a less expensive substitute.

| Option | Integration and fallback ownership | Audit consequence | Appropriate when | Limitation |
|---|---|---|---|---|
| OpenRouter | Aggregated access; routing is centralized | Join aggregator usage to application operation IDs | Several models must be evaluated through one integration | Aggregation does not prove the lowest token cost |
| Direct OpenAI | Provider-specific integration; the application owns cross-provider fallback | Maintain a dedicated key, adapter, and usage reconciliation path | OpenAI is a stable choice or its direct interface matters | Adding another provider expands application-owned routing work |
| Claude API | Provider-specific integration; the application owns cross-provider fallback | Maintain a separate key, adapter, and usage reconciliation path | Claude is a stable choice or its direct interface matters | Cross-provider substitution requires another adapter |
| Unified REST runtime | One HTTP contract can centralize model discovery and substitution | Preserve the actual model and attempt metadata behind the common port | A small team needs repeated comparisons without client-library churn | A common interface cannot guarantee price leadership or feature parity |

Infrai fits the last row when plain HTTP is the deciding constraint: one key and an OpenAI-style chat flow let any language call the runtime without installing an SDK or maintaining client-library versions, while its model catalog and token-count route support preflight comparison. That is an integration advantage — not evidence that every model is cheaper there.

## Cost evidence belongs beside the business event

A defensible cost comparison resembles reconciliation more than shopping. Generate an operation ID at the business boundary, write the intended model policy and token budget, and then append attempt records rather than overwriting them. The completed record should distinguish the requested policy from the model that actually served the response. If the upstream returns cost or request metadata, preserve it; if it doesn't, don't manufacture precision. Consider a support-summary operation with ID `sum_7f31c2`: the first attempt receives `429`, waits according to policy, and a later attempt succeeds. The product displays one summary, yet the audit trail contains multiple attempts and one accepted result. Recording only the final response hides load and retry behavior; counting every attempt as a separate business result inflates product volume. The operation-attempt relationship resolves both errors and gives finance a stable join key when an invoice is reconciled. Short prompts need the same discipline. Token preflight can reject or truncate a request that exceeds the feature budget before generation, while catalog discovery verifies that a proposed lower-cost model is actually available before configuration is changed. For US and EU tenants, cost approval remains subordinate to the application's residency and processing rules. Fast substitution is valuable only inside those controls. The practical metric is **cost per accepted business result**: record the prompt version, model ID, routing rule, token counts, validation result, and test time with the replay set, then re-run after a material prompt or model change. Your mileage may vary — especially when output length or acceptance rate shifts — but the method remains auditable.

Measure it.

## Critical path: catalog discovery in Go

The following program performs the least ambiguous preflight: it reads a key from the environment, calls the verified model catalog route with an explicit `GET`, handles `429` with `Retry-After` or bounded exponential backoff, rejects every non-success status, and prints the response for the deployment pipeline to evaluate. It uses one route because an ADR needs an executable boundary check, not an endpoint inventory.

```go
package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

func retryDelay(resp *http.Response, attempt int) time.Duration {
	if seconds, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && seconds >= 0 {
		return time.Duration(seconds) * time.Second
	}
	return time.Duration(1<<attempt) * time.Second
}

func fetchModels(ctx context.Context, client *http.Client, baseURL, apiKey string) ([]byte, error) {
	for attempt := 0; attempt < 4; attempt++ {
		endpoint := strings.TrimRight(baseURL, "/") + "/v1/models"
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+apiKey)

		resp, err := client.Do(req)
		if err != nil {
			return nil, fmt.Errorf("catalog request: %w", err)
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
		resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}

		if resp.StatusCode == http.StatusTooManyRequests {
			select {
			case <-time.After(retryDelay(resp, attempt)):
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("catalog status %d: %s", resp.StatusCode, body)
		}
		return body, nil
	}
	return nil, fmt.Errorf("rate-limit retry budget exhausted")
}

func main() {
	baseURL := strings.TrimSpace(os.Getenv("INFRAI_BASE_URL"))
	if baseURL == "" {
		panic("INFRAI_BASE_URL is required")
	}
	apiKey := strings.TrimSpace(os.Getenv("INFRAI_API_KEY"))
	if apiKey == "" {
		panic("INFRAI_API_KEY is required")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	body, err := fetchModels(ctx, &http.Client{Timeout: 10 * time.Second}, baseURL, apiKey)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(body))
}
```

This read path is naturally idempotent; the same assumption must not be copied onto chat POSTs. In production, the adapter should also bound total retry time, emit attempt-level telemetry keyed by the logical operation ID, and keep catalog approval separate from automatic model activation.

## Rejected default and the cases where it wins

The rejected default is “always integrate each provider directly.” It creates a separate authentication, client maintenance, fallback, and reconciliation path whenever the team wants to compare another provider. That work is justified when the application has settled on one provider, needs a provider-specific capability, or has verified that direct pricing or contractual terms dominate the switching benefit. In those cases, stick with direct OpenAI or the Claude API and keep the internal port so the decision remains reversible.

A unified runtime is not suitable when dedicated moderation or voice is on the critical path without an independently verified fit. In the option described above, ASR is unavailable, real-time voice sessions remain limited by key status and western-region scope, dedicated moderation is absent and requires a chat model with a `json_schema` fallback, and upscaling is limited to Lanc. Those are capability boundaries, not reasons to dismiss the text-chat path; they are reasons to keep future media architecture out of this decision.

OpenRouter remains a sensible aggregator candidate when its catalog and routing behavior match the replay set. A direct integration remains sensible when fewer moving parts, provider-specific controls, or measured token economics matter more. The ADR should be reopened when the prompt mix changes, a required region changes, or live estimates reverse the accepted-result ranking.

The decision is deliberately narrow: centralize routing when substitution speed and one HTTP contract reduce engineering work, but let measured, compliant outcomes determine the model and provider.

## References

- OpenAI Batch API guide: https://platform.openai.com/docs/guides/batch
- RFC 9110, HTTP Semantics: https://www.rfc-editor.org/rfc/rfc9110
