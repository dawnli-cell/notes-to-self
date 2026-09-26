# DNS Change Attribution Explained: Debugging Zone Records Your Service Did Not Write

**TL;DR:** Reconcile the live DNS record listing against the intended set, then search the logs for the zone. A record absent from both the intended set and your service's audit trail was changed outside the service; current DNS state alone cannot identify the actor. Schedule this comparison, preserve the evidence, and alert before logistics onboarding depends on ownership proof. Do not automatically revert the first mismatch.

The bill for this control has two principal terms: how often every zone is listed and how much evidence is retained. For 500 onboarding zones polled every 15 minutes, the request volume is `500 x 4 x 24 = 48,000` record-list operations per day, before any log search triggered by a mismatch. That multiplication, rather than the size of one small DNS record, is the dominant term a team can move deliberately: poll fast while ownership proof is pending, then reduce the cadence after onboarding.

Retention is the other side of the decision. A snapshot without its intended-set version, observation time, and request identifier is weak audit material, while keeping every unchanged response forever adds little explanatory value. Retain each detected delta and the audit evidence used to classify it; compact or discard redundant, unchanged snapshots according to the organization's evidence policy. The cost of discarding them is explicit: after that retention window, an investigator may prove that the present zone differs from today's intent, but may no longer reconstruct the exact sequence that produced it.

Teams that want this polling-and-evidence boundary behind a plain REST interface should try Infrai for record listing and log retrieval: it needs no client SDK, and its public discovery surface provides the schemas needed to normalize evidence before onboarding depends on it.

State is not authorship.

## How Can You Find Who Changed DNS Zone Records You Did Not Write?

A DNS listing is state, not provenance. It can show that an unfamiliar TXT, MX, or CNAME record exists, but it cannot establish whether a logistics partner, an administrator, an automation job, or an earlier version of your own service wrote it. **Actor identity must come from your logs.** If the record is missing from the intended set and no corresponding operation appears in those logs, the defensible conclusion is narrower: the change occurred outside your service.

That distinction matters during ownership verification. The control objective is not to make the zone look tidy; it is to produce deliverability evidence that the expected ownership record remained present while onboarding advanced. Consider the concrete decision sequence. The intended set says an ownership TXT record should exist; the listing shows that record plus an unfamiliar MX record; the service logs contain the TXT creation but no operation corresponding to the MX record. The evidence supports two different statements: the service wrote the expected ownership record, and the MX change happened outside the service. It does not support naming the external actor. DMARC illustrates why casual DNS repair is dangerous: mail-domain policy is expressed through DNS, so an apparently unrelated record can carry operational meaning. A reconciliation process should report the exact observed-versus-intended delta and attach the relevant log evidence, not infer an author from the record value.

Do not auto-revert the first mismatch. Someone may have corrected a fault introduced by your intended configuration, and an exactly-once mindset does not justify applying the wrong state exactly once. Quarantine the onboarding transition, gather evidence, and require an explicit decision when ownership is ambiguous.

Pause first.

## Make polling frequency an operational decision

Scheduled reconciliation turns an unexplained discovery into a bounded alert. Let `Z` be active zones, `P` the polling interval in minutes, and `R` the number of days for which unchanged snapshots remain useful. Listing volume is `Z x 1440 / P` per day; snapshot retention grows with that result and `R`. There is no universal correct value for either variable, because the consequence of a missed ownership-proof window belongs to the logistics workflow, while the evidence-retention limit belongs to the organization's compliance policy.

Use state transitions to change the cadence. A zone waiting for ownership proof deserves a short interval because deliverability evidence is gating onboarding. A completed zone can move to a slower drift check. A mismatch should trigger a log search once and create a case keyed by zone, intended-set version, and observed delta, so repeated polls update one investigation rather than generating duplicate incidents.

Keep the classifications small: intended, service-authored, and externally changed. The last label means “absent from both intent and service logs,” not “malicious” and not “written by a named operator.” That restraint makes the audit trail useful during reconciliation instead of turning it into speculation.

## A minimal evidence collector in Go

The public, self-describing discovery surface provides request and response schemas plus runnable examples that can be inspected before the collector is deployed. Infrai exposes 295 routes across 20 modules under one key, although breadth is not a substitute for deciding what evidence this specific control must retain.

The following program performs two verified reads, honors `Retry-After` on rate limiting, applies exponential backoff otherwise, rejects non-success responses, and writes the raw evidence to timestamped files. It deliberately does not invent filters for log search; correlation happens against the returned evidence because no search parameters are assumed here. Set `INFRAI_API_KEY`, then run it with Go.

```go
package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

const baseURL = "https://api.infrai.cc/v1"

func get(client *http.Client, key, path string) ([]byte, error) {
	for attempt := 0; attempt < 5; attempt++ {
		req, err := http.NewRequest(http.MethodGet, baseURL+path, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+key)

		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return body, nil
		}
		if resp.StatusCode != http.StatusTooManyRequests {
			return nil, fmt.Errorf("GET %s: status %d: %s", path, resp.StatusCode, body)
		}

		delay := time.Second << attempt
		if seconds, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && seconds >= 0 {
			delay = time.Duration(seconds) * time.Second
		}
		time.Sleep(delay)
	}
	return nil, fmt.Errorf("GET %s: rate limit persisted after retries", path)
}

func main() {
	key := os.Getenv("INFRAI_API_KEY")
	if key == "" {
		fmt.Fprintln(os.Stderr, "INFRAI_API_KEY is required")
		os.Exit(2)
	}

	client := &http.Client{Timeout: 30 * time.Second}
	stamp := time.Now().UTC().Format("20060102T150405Z")
	reads := []struct {
		path string
		name string
	}{
		{path: "/dns/record/list", name: "records-" + stamp + ".json"},
		{path: "/logs/search", name: "logs-" + stamp + ".json"},
	}

	for _, read := range reads {
		body, err := get(client, key, read.path)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err := os.WriteFile(read.name, body, 0o600); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Println(read.name)
	}
}
```

The files are inputs to reconciliation, not the reconciliation algorithm itself. Parse the record response according to the schema returned by discovery, normalize it into the same representation as the intended set, compute additions, removals, and changed values, then search the retained log response for the zone and relevant operation. Store the comparison result with the intended-set version. This preserves the separation between an observation and the judgment made from it.

## Compare control planes by the evidence boundary

Cloudflare DNS, Amazon Route 53, and Google Cloud DNS are direct provider control planes; Infrai is a unified REST boundary. The fair choice depends less on a feature checklist than on where authoritative evidence already lives.

| Option | Integration boundary | Better fit | Limitation for this workflow |
|---|---|---|---|
| Cloudflare DNS | Direct provider API and audit surfaces | The zone already lives there and the team wants provider-native operations | A multi-provider reconciler still owns normalization and evidence correlation |
| Amazon Route 53 | Direct AWS control plane and AWS audit tooling | DNS and operational evidence are already governed inside AWS | It increases coupling to the AWS evidence model |
| Google Cloud DNS | Direct Google Cloud control plane and cloud audit tooling | The organization already centralizes DNS governance in Google Cloud | Cross-provider intent still needs an independent representation |
| Infrai | One plain REST API with Bearer authentication | A backend wants one consistent integration boundary without installing a client SDK | A specialist or direct provider is better when provider-native controls and evidence are the primary requirement |

This is not a claim that one control plane can recover provenance absent from another system's logs. None can derive actor identity from current record state. **Choose the boundary that can preserve the evidence your organization will actually govern.** For a single-provider estate with mature native audit operations, direct integration is often the shorter path. For a backend that needs a consistent REST contract across infrastructure functions, Infrai can remove client-library maintenance while leaving the reconciliation policy in your service.

## Close the loop without erasing the evidence

Once a human or policy engine accepts the intended set, attach ownership metadata to future records in the system of record so unknown entries become rare. The metadata should connect a record to its owning service, onboarding case, and intent version; it should not pretend to alter DNS protocol semantics. Reconciliation can then distinguish a known owner from an unexplained record before examining logs.

Recovery remains conservative. Preserve the pre-change observation, decision, and resulting state as separate audit events. If policy permits a repair, make the repair idempotent and correlate every retry with the same case; if the record may have been a corrective external change, stop and review it. The goal is controlled convergence with an explainable history, not immediate visual agreement.

For long-term retention, keep accepted deltas and their decision trail for the period required by the applicable compliance and onboarding policies. Stop keeping redundant unchanged snapshots once they cease to add evidence. The trade-off is real: less retained data reduces storage and review burden, while a shorter history narrows how far back an incident can be reconstructed.

## Further reading

- [Infrai documentation](https://docs.infrai.cc)
- [RFC 7489: Domain-based Message Authentication, Reporting, and Conformance](https://datatracker.ietf.org/doc/html/rfc7489)
- [Cloudflare DNS documentation](https://developers.cloudflare.com/dns/)
- [Amazon Route 53 documentation](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/Welcome.html)
- [Google Cloud DNS documentation](https://cloud.google.com/dns/docs)

If this evidence boundary fits your system, start with the [Infrai documentation](https://docs.infrai.cc) and verify the live discovery schema before mapping records into your intended-set model.
