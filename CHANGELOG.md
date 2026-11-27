# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres
to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Security

- Honor each account library's `public` flag when constructing the global
  zerostate library dictionary. Private libraries remain available to their
  owning account without being published as globally resolvable libraries.

- Reject a full-block RPC response when its returned block ID differs from the
  requested ID before proof or queue-diff verification and persistence, and
  penalize the responding peer. Add loopback regression coverage for the exact
  response and a valid-but-substituted block response.
