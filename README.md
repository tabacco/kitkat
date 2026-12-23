# kitkat

[![CI](https://github.com/tabacco/kitkat/actions/workflows/ci.yml/badge.svg)](https://github.com/tabacco/kitkat/actions/workflows/ci.yml)
[![Go Report Card](https://goreportcard.com/badge/github.com/tabacco/kitkat)](https://goreportcard.com/report/github.com/tabacco/kitkat)

<img align="left" alt="kitkat-logo" src="https://user-images.githubusercontent.com/965430/48188837-84ef3680-e2f3-11e8-9ccb-006d317be756.png">

Kitkat is a command line Kinesis Streams producer and consumer.

This is a maintained fork of [waltzofpearls/kitkat](https://github.com/waltzofpearls/kitkat), which is no longer maintained.

In producer mode kitkat reads messages from stdin, delimited with new line (\n), and produces them
to the provided Kinesis Streams (--stream or -s)

In consumer mode kitkat reads messages from Kinesis Streams shards and prints them to stdout.

You will be able to produce and consume messages in KPL aggregated record format. This feature is
currently under development.

## Getting started

On macOS, install with Homebrew:

```shell
brew install tabacco/tap/kitkat
```

Or, with Go 1.27+ on your computer, run

```shell
go install github.com/tabacco/kitkat@latest
```

To see the usage of kitkat, run

```shell
$> kitkat --help

# Producer usage
$> kitkat p --help
$> kitkat produce --help

# Consumer usage
$> kitkat c --help
$> kitkat consume --help
```

## Examples

Read messages from stdin, produce to `my-demo-stream`

```shell
$> kitkat p -s my-demo-stream

# Use a non default AWS profile name
$> AWS_PROFILE=my-profile kitkat p -s my-demo-stream

# Enable verbose mode, which prints shard ID and sequence number
# from the newly produced message
$> AWS_PROFILE=my-profile kitkat p -s my-demo-stream -v

# Tail syslog and pipe to kitkat producer
$> tail /var/log/syslog | AWS_PROFILE=my-profile kitkat p -s my-demo-stream -v
```

Consume and tail messages from `my-demo-stream`

```shell
$> kitkat c -s my-demo-stream

# Use a non default AWS profile name
$> AWS_PROFILE=my-profile kitkat c -s my-demo-stream

# Enable verbose mode, which prints stream info, message shard ID
# and message sequence number
$> AWS_PROFILE=my-profile kitkat c -s my-demo-stream -v
```

<p align="center"><strong>Enjoy!</strong></p>
<p align="center">
  <img alt="kitkat-animated" src="https://user-images.githubusercontent.com/965430/48188771-638e4a80-e2f3-11e8-8a9b-122b1db424c4.gif">
</p>

## Releasing

Run the **Release** workflow from the Actions tab with a version like `v1.2.3`. It runs the tests,
tags the commit, builds signed and notarized macOS binaries, publishes a GitHub release, and updates
the cask in [tabacco/homebrew-tap](https://github.com/tabacco/homebrew-tap).

The workflow needs these repository secrets:

| Secret | Value |
|--------|-------|
| `HOMEBREW_TAP_GITHUB_TOKEN` | Fine-grained token with Contents read/write on `tabacco/homebrew-tap` |
| `MACOS_SIGN_P12` | Base64 of the Developer ID Application certificate exported as `.p12` |
| `MACOS_SIGN_PASSWORD` | Password of that `.p12` |
| `MACOS_NOTARY_ISSUER_ID` | App Store Connect API issuer ID |
| `MACOS_NOTARY_KEY_ID` | App Store Connect API key ID |
| `MACOS_NOTARY_KEY` | Base64 of the App Store Connect API key `.p8` file |
