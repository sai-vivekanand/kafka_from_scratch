# Kafka from Scratch (Go)

A from-scratch implementation of a Kafka broker in Go, built to learn distributed systems
fundamentals — wire protocol encoding/decoding, TCP socket handling, event loops, and
request/response framing.

Inspired by the CodeCrafters "Build Your Own Kafka" challenge, which provided the test
harness and protocol specification.

## What's implemented

- TCP server handling concurrent client connections
- Kafka wire protocol parsing (request/response framing, variable-length encoding)
- ApiVersions API request/response
- Fetch API request handling
- [Add whatever else you actually built — be specific]

## Architecture

[Brief description of how your code is structured — main loop, connection handling,
protocol layer, etc. A short paragraph or a few bullets.]

## What I learned

- How Kafka's binary wire protocol is framed (request headers, correlation IDs,
  variable-length integers, compact arrays)
- Patterns for parsing length-prefixed binary protocols in Go
- TCP server design with concurrent connection handling using goroutines
- [Anything else specific that stuck with you]

## Running locally

Requires Go 1.22+

\`\`\`bash
./your_program.sh
\`\`\`

The broker listens on port 9092 by default.

## Acknowledgment

The challenge structure, test harness, and protocol stages come from
[CodeCrafters](https://codecrafters.io). The implementation in `app/` is mine.