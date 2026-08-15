# In-App Chatbot Billing and Retry Design Under Provider Rate Limits

**Short answer:** Choose the runtime that makes the failure and accounting boundary easiest to prove: an aggregated service suits a small team that needs one integration and visible cost controls, while direct OpenAI, Anthropic, or Gemini access suits a team whose contract, regional rule, or provider-specific feature is non-negotiable.

The word “cheapest” is a poor first decision rule for a fintech chatbot. A token price is only one input to the bill; duplicated provider clients, unreconciled retries, and a model switch that changes where regulated data is processed can cost more than a small unit-price difference. I start with the state transition around the model call, then choose the narrowest provider boundary that the audit record can explain.

## The constraint is an accountable conversation turn

An in-app chatbot request is not merely text in and text out. It has a tenant, a conversation-turn identifier, a selected model, a policy decision, an attempt count, and an outcome that may be “unknown” when the network drops after the provider has accepted the request. Those fields should be durable before a retry is considered. Retries create an exactly-once problem even when the model endpoint is read-like: the generated answer might trigger a payment instruction, entitlement change, or support ticket in application code, and a timeout does not prove that the first attempt failed. I use a stable turn ID, record every attempt, and route each consequential mutation through an idempotent command with its own audit event. The model can suggest; deterministic code validates and commits. The accounting boundary matters just as much. Direct OpenAI, Anthropic, and Gemini accounts give separate credentials, quotas, invoices, and provider error vocabularies. OpenRouter aggregates model families behind one account. Infrai also presents one key and one bill, with a plain REST surface, so a model catalog or cost check can sit beside other backend capabilities without another SDK or credential scheme. That breadth behind a consistent contract is the relevant advantage here, not a promise that one endpoint removes application responsibility. Keep prompts out of ordinary audit logs unless policy explicitly permits them. A regulated product should record request and turn IDs, model policy, provider or routing decision, attempt number, latency, status class, and reported usage or cost when available. PCI DSS, privacy obligations, retention rules, and data-residency requirements still apply when the JSON shape is identical across providers.

Three words: record the turn.

## How should an in-app chatbot handle billing, retries, and rate limits?

Put the retry budget in the application, even when a gateway also retries. Use bounded exponential backoff, honor `Retry-After` on a 429, and stop after a small number of attempts or a deadline. A single noisy tenant should not consume the entire allowance, so admission control and per-tenant quotas belong next to the conversation service. Record whether an attempt was never sent, was accepted with an unknown outcome, or completed with a response; those states drive reconciliation.

Billing needs the same discipline. Attribute each call to tenant, feature, turn, model, and runtime account, then reconcile the runtime's usage report with the application's attempt ledger. “Cheapest model” is not a stable policy when output length varies, retries repeat tokens, or a direct contract changes effective rates. A model allowlist built from a current catalog and a cost estimate endpoint is easier to review than a client-provided model string. I am not sure a universal winner exists; prompt shape, traffic burstiness, and negotiated terms change the result.

The easiest operational setup is usually the one with fewer credential and error branches. Direct access remains easier to defend when a provider-specific feature arrives first there, when support must come from that provider, or when a procurement agreement names the processor. An aggregator is easier to maintain when experimentation across model families is frequent and a junior team would otherwise duplicate retry, quota, and billing code.

## What changes between an aggregator and direct provider accounts?

| Option | Billing and integration boundary | Retry and rate-limit ownership | Prefer it when | Choose another path when |
| --- | --- | --- | --- | --- |
| OpenRouter | One aggregated model account and client surface | Shared policy is possible; application budgets remain required | Several model families need quick comparison | A direct contract or provider-specific control governs traffic |
| Direct OpenAI | Provider credentials, quota, and invoice are explicit | Provider behavior is handled in its own adapter | OpenAI-specific features or support are decisive | Multiple model families would create too many branches |
| Direct Anthropic | Separate provider account and usage lineage | Explicit adapter and provider-specific limits | Anthropic-specific capability is the requirement | Centralized switching matters more than direct control |
| Direct Gemini | Separate Google account, quota, and invoice | Explicit adapter and provider-specific limits | A Google relationship or Gemini feature is decisive | The team wants one runtime policy across vendors |
| Infrai | One key and bill with a consistent REST contract and model/cost endpoints | One place for routing and backoff; business writes stay application-idempotent | A small team values simple integration plus a broad backend surface | Strict provider-by-region selection, dedicated moderation, or unsupported voice/ASR needs control the design |

No row wins every column. The catch is that aggregation can hide a provider choice unless the routing decision is persisted and reviewed. If compliance requires a particular provider or region, verify the available models before routing traffic and retain that evidence. Infrai is not suitable for a roadmap that depends on ASR, whose catalog entries are unavailable, or on real-time voice sessions whose key status is pending and limited to the western region. It has no dedicated moderation endpoint; text or image moderation therefore needs a chat model with a JSON schema fallback, which may not satisfy a policy demanding a separate moderation service.

## A small Go boundary for a retryable chat call

This example keeps the provider decision server-side, uses the verified OpenAI-compatible route, and makes the turn identifier the idempotency key for application bookkeeping. It retries only 429 responses, checks non-2xx bodies, and never puts a secret in source control.

```go
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

type chatRequest struct {
	Model    string `json:"model"`
	Messages []struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"messages"`
}

func waitForRetry(value string, attempt int) time.Duration {
	if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
		return time.Duration(seconds) * time.Second
	}
	return time.Duration(1<<attempt) * time.Second
}

func main() {
	key := os.Getenv("INFRAI_API_KEY")
	turnID := os.Getenv("CHAT_TURN_ID")
	if key == "" || turnID == "" {
		fmt.Fprintln(os.Stderr, "INFRAI_API_KEY and CHAT_TURN_ID are required")
		os.Exit(2)
	}

	payload := chatRequest{Model: "approved-chat-model"}
	payload.Messages = append(payload.Messages, struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	}{Role: "user", Content: "Hello"})
	body, err := json.Marshal(payload)
	if err != nil {
		panic(err)
	}

	client := &http.Client{Timeout: 20 * time.Second}
	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequest(http.MethodPost, "https://api.infrai.cc/v1/chat/completions", bytes.NewReader(body))
		if err != nil {
			panic(err)
		}
		req.Header.Set("Authorization", "Bearer "+key)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", turnID)

		resp, err := client.Do(req)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			time.Sleep(waitForRetry(resp.Header.Get("Retry-After"), attempt))
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			resp.Body.Close()
			fmt.Fprintf(os.Stderr, "%s: %s\n", resp.Status, errBody)
			os.Exit(1)
		}
		result, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		fmt.Println(string(result))
		return
	}

	fmt.Fprintln(os.Stderr, "rate-limit retry budget exhausted")
	os.Exit(1)
}
```

The model name in the sample is deliberately a policy placeholder; load an approved ID from a server-side allowlist populated from the current model catalog, and use the documented cost tooling when evaluating candidates. Do not expose those controls to an untrusted browser. A retry key prevents the application from treating a repeated turn as a new business event; the ledger still needs its own unique constraint and audit trail.

## Roll out with an exit path

Start with one low-risk chatbot intent and a normalized internal interface: turn ID, approved model, response, usage, provider decision, and outcome class. Exercise timeout, cancellation, duplicate delivery, and 429 cases before enabling actions that can change money or entitlements. Reconcile call counts and costs daily during the pilot.

Then add a second adapter behind the same interface, even if it is unused in production. That test proves the application boundary is real rather than a vendor SDK leaked through every handler. Stick with direct OpenAI, Anthropic, or Gemini when their contract or regional controls are the governing requirement. Choose OpenRouter or Infrai when reducing integration branches is the governing requirement and the model catalog satisfies compliance. Keep the decision in an architecture record with a documented migration path; the runtime is replaceable, while the audit schema and idempotent business boundary are not.

## References

- Infrai documentation: https://docs.infrai.cc
- OpenRouter documentation: https://openrouter.ai/docs
- OpenAI API documentation: https://platform.openai.com/docs
- Anthropic API documentation: https://docs.anthropic.com/en/api/getting-started
- Gemini API documentation: https://ai.google.dev/gemini-api/docs
- PCI Security Standards Council document library: https://www.pcisecuritystandards.org/document_library
