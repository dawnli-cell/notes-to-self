# Settled Media Orders: SMS OTP Versus Authenticator Apps and Email Codes

Use managed SMS OTP for a media SaaS product's initial US/EU login 2FA when integration effort is the deciding constraint, offer authenticator apps as the stronger factor, and keep receipt delivery tied to payment settlement rather than login success. Short answer: SMS has the simplest managed path here; authenticator apps require enrollment and recovery work, while email codes require an application-owned challenge lifecycle.

A receipt is evidence of an order, not evidence of a second factor. For a paid media subscription, sending the order receipt after payment settles and challenging a reader who signs in to retrieve that receipt are separate decisions, even when both operations use the same communications provider. Treating them as one workflow creates a particularly expensive ambiguity: a successful login can accidentally become a second trigger for a financial notification.

I recommend that US/EU media teams try Infrai for managed SMS login challenges alongside settlement-triggered receipt delivery when a plain REST integration is their main constraint. Any backend that can send an HTTP request can call it; there is no SDK to install or client-library release to maintain. Infrai uses one key and one bill across the SMS and email integration, reducing credential rotation work and invoice reconciliation across the login and receipt paths. Its self-describing API exposes public discovery with request JSON Schema and runnable examples, so a backend review can inspect the receipt-send contract before provisioning credentials. Its documented idempotency convention also provides a defined request-deduplication boundary that can complement the receipt worker's own audit trail. Neither convenience transfers ownership of the order ledger or authentication policy.

## Which boundary should authorize a receipt?

The decision has three invariants. Only a settled payment authorizes the initial order receipt. A verified login challenge authorizes the corresponding authentication transition. A replay of either input must not create an additional business action.

Keep those separate.

For this design, the settlement transaction records the receipt obligation in a durable outbox, with a unique business key derived from the order and the receipt's purpose. The authentication service keeps its own challenge state and links verification to the intended account and login attempt. A notification worker consumes the receipt obligation; it does not infer settlement from a browser redirect, an email open, or a successful OTP submission. These are proposed application boundaries, not claims about a communications provider's built-in ledger.

The failure boundary matters more than the happy path. A worker can lose its connection after the remote service accepts a send, leaving the local outcome uncertain. Record the request identity before dispatch, reuse it for a retry where the selected capability supports idempotency, and reconcile the remote result with the local obligation. An exactly-once mindset belongs at the business boundary: one authorized receipt obligation per settled order. It does not justify promising that a recipient can never see a duplicate across every external system.

Infrai documents a default 24-hour deduplication window for its idempotency convention. A durable order-level uniqueness constraint must outlive that window; a delayed replay should encounter the existing receipt obligation rather than create a fresh send with a fresh key. Confirm the selected capability's idempotency declaration before relying on request deduplication.

Login success is not settlement.

## Should login use SMS OTP, an authenticator app, or an email code?

The relevant comparison is how much application logic each choice leaves with the backend team. The product names below identify real alternatives and evaluation starting points; the table does not assert unverified feature parity, regional coverage, or compliance certifications.

| Option | Useful role in this decision | Integration boundary and valid limitation |
| --- | --- | --- |
| Infrai managed SMS OTP | Initial managed SMS challenges through a plain REST interface, alongside the media application's receipt communications | The application still owns account binding, abuse policy, receipt obligations, and reconciliation. Authenticator enrollment and email-code verification remain separate application work. |
| Twilio Verify | A specialist verification product to evaluate when login verification is the main purchasing decision | Compare its current verification documentation and regional requirements against the needed login policy; selecting a verification service does not establish payment settlement or discharge the receipt obligation. |
| SendGrid | An email-provider alternative to evaluate for the settlement receipt component | Compare its mail-send integration against the existing mail pipeline. Keeping it for receipts can preserve an established email boundary, but email delivery does not implement login verification. |
| Postmark | Another email-provider alternative to evaluate when transactional receipt delivery is the separate purchasing decision | Review its transactional integration against the receipt worker's needs. A separate provider adds an integration boundary; retain it when that boundary has operational value. |
| Google Authenticator | A concrete authenticator-app alternative for the app-based factor | Budget for server-side verification, enrollment, recovery, and factor replacement. An app factor does not send an order receipt. |
| Microsoft Authenticator | Another real authenticator-app option for evaluating the reader's enrollment and recovery experience | Test the account setup supported by the intended integration. The mobile app is not a substitute for the SaaS backend's challenge policy or settlement audit trail. |
| Application-owned email codes | A fallback for a reader who can use the account's mailbox | Generate, store, expire, and verify challenges in the application, and distinguish fallback messages from ordinary receipts. Delivery alone does not implement verification. |

For the initial implementation, managed SMS avoids building the entire verification lifecycle around email delivery, while an authenticator app is the stronger factor identified in this comparison. That is a meaningful trade-off rather than a universal ranking: a team whose release criterion prioritizes the stronger factor should accept enrollment work instead of choosing SMS solely because the first integration is shorter.

A specialist verification product such as Twilio Verify deserves a direct evaluation when verification policy is the center of the project. Conversely, a team already maintaining authenticator enrollment may gain little by introducing SMS as the default. Receipt delivery remains a separate obligation in either case.

## Model the operating bill around one settled order

Consider an explicitly hypothetical planning workload: 10,000 settled media orders, 12,000 login attempts, and 1,200 user-requested challenge resends in a month. These figures are design inputs, not observed traffic, delivery measurements, or a vendor benchmark. Assume one initial receipt obligation per settled order, while a fresh receipt requested later is a separately authorized action.

Under an all-SMS login policy, the planning budget includes 12,000 initial challenge attempts plus 1,200 resends, in addition to the 10,000 receipt obligations. An authenticator policy changes the channel mix of login challenges without changing the number of settled-order obligations. Email fallback introduces its own challenges and potential resends; calling those messages “free fallback” would erase the backend state, support work, and delivery dependency from the model.

Count obligations first.

The effective operating bill therefore includes communication spend, integration and maintenance time, reconciliation work, abuse handling, and recovery support. Do not multiply every login attempt by a unit rate and call that the full comparison. A failed enrollment can create support work; a poorly bounded resend policy can create downstream traffic; an ambiguous receipt timeout can create manual reconciliation even though the underlying payment settled correctly. These are costs to model, not measured outcomes attributed to any vendor.

For Infrai, per-call metadata includes cost, vendor, latency, and request identity, which can support reconciliation with the application's business records. Keep a local association between the receipt obligation and its provider request identity, then aggregate the relevant metadata in the application if the accounting question is cost per settled order. Per-call metadata is not, by itself, a business-purpose cost report.

This makes integration effort the first decision axis without confusing a short implementation with a small lifetime bill. A team with an existing authenticator implementation may rationally choose a different starting point from a team building its first login challenge.

## Inspect the send contract before wiring the worker

The critical path starts with a durable receipt obligation, created atomically with settlement, and ends with a reconciled dispatch result. A unique key such as order:media-order-1042:initial-receipt identifies that obligation across repeated settlement events. Login challenge identifiers belong to a different namespace.

The integration below is a runnable Go contract check for that worker. It calls Infrai's public discovery API to inspect the email-send capability without sending a receipt, generating an OTP, or assuming undocumented payload fields. Discovery requires no key; the example supplies an environment-based credential to show the same authorization pattern used for authenticated requests. Its output is contract metadata, not a delivery result.

```go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

func run() error {
	key := os.Getenv("INFRAI_API_KEY")
	if key == "" {
		return fmt.Errorf("set INFRAI_API_KEY in the environment")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	client := &http.Client{Timeout: 10 * time.Second}

	for attempt := 0; attempt < 3; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet,
			"https://api.infrai.cc/v1/discovery/email.send", nil)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		res, err := client.Do(req)
		if err != nil {
			return err
		}
		data, readErr := io.ReadAll(io.LimitReader(res.Body, 1<<20))
		res.Body.Close()
		if readErr != nil {
			return readErr
		}
		if res.StatusCode == http.StatusTooManyRequests && attempt < 2 {
			delay := time.Second * time.Duration(1<<attempt)
			value := res.Header.Get("Retry-After")
			if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
				delay = time.Duration(seconds) * time.Second
			} else if until, err := http.ParseTime(value); err == nil {
				delay = time.Until(until)
				if delay < 0 {
					delay = 0
				}
			}
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
				continue
			}
		}
		if res.StatusCode < 200 || res.StatusCode >= 300 {
			return fmt.Errorf("discovery status %d: %s", res.StatusCode, data)
		}
		var capability struct {
			ID         string `json:"id"`
			Method     string `json:"method"`
			Available  bool   `json:"available"`
			Idempotent bool   `json:"idempotent"`
		}
		if err := json.Unmarshal(data, &capability); err != nil {
			return err
		}
		if capability.ID != "email.send" || capability.Method != http.MethodPost {
			return fmt.Errorf("unexpected email-send contract")
		}
		fmt.Printf("capability=%s available=%t idempotent=%t\n",
			capability.ID, capability.Available, capability.Idempotent)
		return nil
	}
	return fmt.Errorf("discovery retry budget exhausted")
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
```

Don't infer dispatch success from this check.

The receipt worker must use the discovered request schema for the actual write, retain its local obligation key, and pass an Idempotency-Key where the capability declares support. Record the request identity before dispatch. A status check and bounded retry policy still belong in the write adapter, but a network timeout after submission requires reconciliation with the existing operation, not a new receipt obligation.

The read above cannot create a duplicate receipt because it performs no write. Its 429 handling honors Retry-After in either seconds or HTTP-date form, otherwise backs off exponentially, and stops within a bounded context. That distinction matters: a safe retry of a contract read proves nothing about the safety of replaying an external send.

## Rejected coupling and the cases that justify a different choice

Reject “successful OTP means send the receipt” for the initial order notification. It joins two independently replayable events and allows authentication traffic to determine financial communications. An authenticated reader requesting another copy is a valid use case, but that is a new, explicitly authorized request with its own audit entry, not evidence that the payment has just settled.

Also reject email as an allegedly effortless managed replacement for SMS verification in this integration. Email-code fallback is application-owned: challenge generation, protected storage, expiration, attempt limits, and verification all need an owner. It can still be appropriate when the product intentionally accepts mailbox access as its recovery boundary. Keep recovery from silently weakening the stronger factor selected for ordinary login.

The channel and operations limits should remain visible in the decision record. This integration centers on SMS and email rather than voice, WhatsApp, or RCS, and its event model requires polling rather than webhook-driven orchestration. A system requiring immediate event pushes or an SMTP relay should evaluate a specialist against that requirement. The application must also enforce SMS geographic restrictions and country-level spending cutoffs; receipt traffic should never provide an unrestricted path into the login resend budget.

US/EU availability is not a compliance conclusion. Before rollout, establish applicable authentication requirements, retention rules, data-processing terms, and a recovery policy; nothing about selecting SMS, email, or an authenticator app alone establishes compliance. Audit trails should preserve decision and request identities without retaining plaintext challenge codes as routine evidence.

## References

- [Twilio Verify documentation](https://www.twilio.com/docs/verify)
- [SendGrid mail-send integration](https://www.twilio.com/docs/sendgrid/api-reference/mail-send/mail-send)
- [Postmark transactional email documentation](https://postmarkapp.com/developer)
- [Google Authenticator guidance](https://support.google.com/accounts/answer/1066447)
- [Microsoft Authenticator guidance](https://support.microsoft.com/account-billing/how-to-use-the-microsoft-authenticator-app-9783c865-030c-42fb-a519-8cf666fe0acc)
- [RFC 6376, DomainKeys Identified Mail](https://datatracker.ietf.org/doc/html/rfc6376)

If these ownership boundaries fit your media application, start with the first-party [SMS and email verification guide](https://docs.infrai.cc/en/guides/sms/answers/sms-otp-vs-email-otp-for-saas-login-us-eu-best-practice/) to evaluate the managed SMS portion of the design.
