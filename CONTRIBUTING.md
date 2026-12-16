# Contributing to natsjspubsub

Describe the behavior you want to change and how to reproduce it. For a bug
fix, include a regression test that fails before the fix. For changes to
delivery or recovery, explain what happens to pending messages and durable
consumers in both pull and push modes.

## Local checks

Use Go 1.27 or later. The tests start their own JetStream servers on loopback.
Run these checks from the repository root before submitting a change.

```sh
gofmt -l .
go mod tidy -diff
go vet ./...
go test -race -shuffle=on -count=1 -timeout=8m -cover ./...
```

The formatting and module checks should produce no output. See the
[testing guide](README.md#testing) for focused conformance, failover and
load tests. In your pull request, list the checks you ran and any limitations.
Update Go documentation and examples when public behavior changes.

## AI-assisted contributions

AI assistance is welcome. Contributors are responsible for understanding,
reviewing, testing and maintaining the changes they submit. The same quality,
correctness and [licensing](LICENSE) standards apply to every contribution.

Disclose substantial AI assistance in each affected commit. Describe which
parts the tool helped develop in the commit body or pull request, then add
an `Assisted-by` trailer after a blank line at the end of the commit message.
This example shows how to credit OpenAI Codex.

```text
Test pull recovery after a quorum outage

OpenAI Codex helped implement the cluster fixture and redelivery checks.

Assisted-by: OpenAI Codex
```

Use the name of the tool you used. Record human review or approval only
after the reviewer has explicitly confirmed it. Automated checks and AI
reviews do not establish human approval.
