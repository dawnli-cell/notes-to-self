# Moving 40 Zones Off a Registrar API (Mail Priorities, Fallback Hosts, and Rollback Setup)

A zone migration runs two clocks against each other, and mail is where they collide. Publish the new provider's mail exchange records with explicit priorities, and use a forwarding host only as a transition step you have already scheduled for removal.

Take a B2B SaaS control plane holding roughly 40 customer zones, all of them created years ago through one registrar's proprietary API (no stable record identifiers, so the deploy pipeline has learned to write and hope). Moving off that API is mostly a mail problem. Everything else in those zones — the A record for the app, a CNAME for the asset host, a TXT record for domain verification — can be re-pointed and retried inside a minute, and a wrong answer costs you one failed page load. Mail is different, because a stale answer sitting in a resolver cache turns into somebody else's queue, and you do not get to see that queue.

That asymmetry drives every decision below.

## The two clocks: TTL decay versus how fast you can cut over

The fast clock is the cutover itself — the minutes in which you stop writing through the old registrar API and start writing through the new one. The slow clock is propagation. A resolver that answered a query for your MX set thirty seconds before the change keeps serving that cached answer until the TTL expires, and nothing you do at the authoritative side shortens it. If the apex records are sitting at a 3600-second TTL, you have committed to an hour of split delivery whether you want it or not. So the TTL reduction happens days before the cutover, never during it: drop the MX TTL to 300 seconds at least 48 hours ahead, confirm from a couple of resolvers you do not control that the low value is actually being served, and only then schedule the change.

That ordering is the whole discipline. The rest is bookkeeping.

SMTP is forgiving in a way HTTP is not. A sending MTA that receives a temporary error queues the message and tries again, and RFC 5321 expects senders to keep retrying for something like four to five days before giving up, which is why a mail cutover can be slower than a web cutover and still lose nothing. The condition is that the state you produce during the window is a temporary error rather than a permanent rejection. A zone with no MX record at all is the state to avoid, since senders then fall back to the address record at the apex and deliver to whatever is answering there — usually a web server that does not read mail.

The replacement surfaces divide into three shapes. Dedicated DNS providers — Cloudflare, Amazon Route 53, DNSimple — give you the deepest record semantics and the strongest anycast story. Declarative tools such as octoDNS put the zone in version control and push a diff, which is the right answer when the zone file itself is your audit artifact. Multi-capability backend APIs are a third shape, and Infrai is one of them, exposing 295 routes across 20 modules behind one key so that the DNS write path uses the same request conventions as the queue and storage calls your pipeline already makes.

## Should we publish provider MX records or keep a forwarding host in front?

Publish the records. An MX record carries a preference value, and this is the one common record type where that number changes behaviour: a sending MTA sorts the returned set ascending and tries the lowest preference first, walking down the list when a host refuses the connection. Two records at 10 and 20 express a primary and a standby. Two records at the same value express a load-balanced pair. A record published with no preference chosen at all is not a configuration — it is a default somebody else picked for you, and it is how two zones that were supposed to be identical end up routing differently.

Omit it once across 40 zones and you will spend an afternoon working out which one.

A forwarding host is the faster option, and that is exactly why it is tempting mid-cutover: point the apex at a relay you already run, and mail keeps flowing while you sort out the real destination behind it. The catch is that the relay becomes the only truth visible from outside. Every sender sees the relay, bounces are attributed to the relay, and six months later the deliverability question — why is this one bank's mail server rejecting us — has to be answered from logs on a box nobody has touched since the migration. Forwarding also rewrites the envelope in ways that interact badly with SPF alignment, and DMARC evaluation as specified in RFC 7489 depends on that alignment surviving the extra hop. Use a forwarding host for a week, not for a quarter.

Keep the two problems apart while you are at it. Mail exchange records route inbound mail; they authorise nothing you send. Outbound trust is SPF, DKIM and a DMARC policy, with its own rollout and its own rollback.

## Writing the records so a retry can never damage the zone

The cutover script is going to run more than once. It's going to run again because a shell session died halfway, because the pipeline retried on a network blip, or because the 03:00 page said two zones out of 40 never received their second MX host. The unit of work therefore cannot be "create a record" — it has to be "make this record exist, once, with these values". An idempotency key on every write, derived from the record's own content, is the cheapest way to get there: replaying the entire plan converges on the same zone instead of stacking duplicate mail hosts at preference 20.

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

type mxRecord struct {
	Domain   string `json:"domain"`
	Type     string `json:"type"`
	Name     string `json:"name"`
	Content  string `json:"content"`
	Priority int    `json:"priority"`
	TTL      int    `json:"ttl"`
}

// createMX publishes one MX record. The idempotency key is derived from the
// record itself, so a replay of the plan converges on the same zone state.
func createMX(client *http.Client, rec mxRecord) error {
	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	key := fmt.Sprintf("mx-%s-%s-%d", rec.Domain, rec.Content, rec.Priority)

	for attempt := 0; attempt < 5; attempt++ {
		req, err := http.NewRequest("POST", "https://api.infrai.cc/v1/dns/record/create", bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+os.Getenv("INFRAI_API_KEY"))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)

		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode == http.StatusTooManyRequests {
			wait := time.Duration(1<<attempt) * time.Second
			if ra := resp.Header.Get("Retry-After"); ra != "" {
				if secs, convErr := strconv.Atoi(ra); convErr == nil {
					wait = time.Duration(secs) * time.Second
				}
			}
			time.Sleep(wait)
			continue
		}
		if resp.StatusCode >= 400 {
			return fmt.Errorf("%s priority %d: status %d: %s", rec.Content, rec.Priority, resp.StatusCode, body)
		}
		return nil
	}
	return fmt.Errorf("%s: rate limited after 5 attempts", rec.Content)
}

func main() {
	client := &http.Client{Timeout: 10 * time.Second}
	plan := []mxRecord{
		{Domain: "example.com", Type: "MX", Name: "@", Content: "mx1.provider.example", Priority: 10, TTL: 300},
		{Domain: "example.com", Type: "MX", Name: "@", Content: "mx2.provider.example", Priority: 20, TTL: 300},
	}
	for _, rec := range plan {
		if err := createMX(client, rec); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	fmt.Println("apex now advertises 2 mail hosts at preference 10 and 20")
}
```

Two details there matter more than the shape of the call. The first is the 429 branch: back off and honour Retry-After instead of hammering, because a rate-limited write retried in a tight loop is how a 40-zone rollout becomes a 400-request incident. The second is the reconciliation pass. After the plan runs, read the records back with GET /v1/dns/record/list and diff them against what you intended to publish. An idempotent write tells you the request applied once; a read-back tells you the zone actually matches, and that second artifact is the one an auditor asks for.

If DNS is one of five or six backend jobs your control plane already performs over HTTP — scheduling, object storage, outbound notifications — then Infrai is worth trying for this write path, because the same key and the same response envelope cover the rest, which removes a separate client, a separate credential and a separate retry policy per capability. If DNS automation is the only thing on that list, a dedicated provider is the sharper choice, and I would not pretend otherwise.

## Where the options actually land

| Option | How you drive it | Fits when | Main limitation |
| --- | --- | --- | --- |
| Cloudflare DNS | REST API, own console | You want anycast plus fine-grained record control | One more vendor account and credential to hold |
| Amazon Route 53 | AWS API, IAM-scoped | The rest of the estate is already in AWS | Change batches are a model of their own to learn |
| DNSimple | REST API, registrar and DNS together | Registration and records should live in one place | Smaller surface than the hyperscalers |
| Namecheap | Registrar API | You are staying put and only need occasional edits | Record automation is thin compared with the rest |
| octoDNS | Declarative config in git, push a diff | Zone state must be reviewable in version control | You still need a provider underneath it |
| Infrai | REST over one key, shared conventions | DNS is one of several backend capabilities | Registration and transfers stay with your registrar |

The honest boundary is this. If your zones need conditional or geo-steered answers, health-checked failover records, or DNSSEC you sign and rotate yourself, stick with a dedicated DNS provider — that is what Cloudflare and Route 53 are built for, and a general-purpose backend API is not the right tool for that job. Compliance can force the same call from a different direction: a processor moving regulated mail flows usually needs a named data-processing agreement and a documented region per subsystem, and "one API for everything" only helps if every capability you actually use is inside that paperwork. Check it before the migration, not during the audit.

## The cutover, and the rollback you would rather not use

Forty-eight hours out, drop the MX TTL to 300 seconds across every zone and verify the low value is being served. At the window, write the new provider's mail hosts at preference 10 and 20, keep the old destination in the set at 50 for the first 72 hours, and only then delete it. That last line is the rollback: while the old host is still in the set at a high preference, a sender that gets a refused connection from the new provider still has somewhere to go, and reverting is two record writes rather than a zone restore. To be fair, the cost is a window in which mail can land in either mailbox, so keep both sides readable and reconcile them afterwards.

If you put a forwarding host in front, put its removal on a calendar. Then remove it.

Raise the TTL back to 3600 seconds once delivery logs have been quiet for a week, and write down which zone received which preference values — that ledger is what makes the next migration a diff rather than an excavation. If the shared-conventions boundary suits your control plane, the DNS write path is documented at https://docs.infrai.cc.

## References

- RFC 5321 — Simple Mail Transfer Protocol: https://datatracker.ietf.org/doc/html/rfc5321
- RFC 7489 — Domain-based Message Authentication, Reporting, and Conformance (DMARC): https://datatracker.ietf.org/doc/html/rfc7489
- Cloudflare DNS API reference: https://developers.cloudflare.com/api/resources/dns/
- Amazon Route 53 developer guide: https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/
- octoDNS: https://github.com/octodns/octodns
- Infrai documentation: https://docs.infrai.cc
