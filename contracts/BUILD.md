# Rebuilding genesis contract code

The genesis BOCs come from the four in-tree Tolk entrypoints declared in
`wrappers/{Config,Elector,ElectorPoA,Slasher}.compile.ts`. Build from the
repository root at a fixed source commit:

```sh
cd contracts
yarn install --frozen-lockfile
yarn build --all
```

`scripts/build-contracts.sh` converts each `build/*.compiled.json` `hex`
field to a code-cell BOC. It embeds Config, Elector and Slasher in `cli/res/`;
ElectorPoA is built but is not the selected genesis elector. The compiler is
`@ton/tolk-js` 1.0.0, resolved by `contracts/yarn.lock` with integrity
`sha512-OWFybjqo7MYZBB2XSuALEaH3uMJQeQHKbpbTmCWXJYnZskhPT4jwBshZ0gDvTskag++rwyPkcYTNJsfi6ngMXw==`.
The host tools used for the reproducibility check were Node v22.18.0, Yarn
v1.22.22, jq 1.7 and xxd 2023-10-25.

Two fresh exports of source commit
`ddfc918e140ad5999b2bc9a449fbdd524594acb8` were installed separately
with `yarn install --frozen-lockfile` and built with `yarn build --all`.
Both produced byte-identical BOCs and code roots:

| Contract | BOC SHA-256 | Code root hash |
| --- | --- | --- |
| Config | `c7865f0b673c0b08979168511c516a26b40801e12380d7a31cb5cc79a7cc73aa` | `af09e2e7eae6c9aefdf9a746cebce2916abc1bcc4de7b86d5c319bcd35133588` |
| Elector | `75ffaece7ba33ab65c2440443696d649dbfa6e981d24d96c357233883a0c966e` | `61a7c5e413a5f2d721b2aba7c25b348ac6540d16ad85bbbe30a0ac3aba8d887f` |
| ElectorPoA | `77d6e472efe89d03818ff3b5d7aedd9c5fb6cef4063c57e23409c5fd85dfe1f3` | `20c4ce8bae04079ced40e5382f0c4d420c9f3a1f36336cd58aafd8ef0967cd92` |
| Slasher | `3cb00789b11c75ad9989193037c80ec82575ba3e73c7c2bc02d499c7189c6826` | `40ded461b4341365063870246c486bdd33760dc61e96b98478308f7ef8b09369` |

Run `scripts/build-contracts.sh --check` from the repository root before every
genesis generation. It rebuilds all four entrypoints, checks their root and
byte hashes against `cli/res/contract-code-hashes.json`, and compares the
three embedded BOCs byte for byte. CI runs the same check. When contract
sources change, update the manifest and embedded BOCs together from a
reproducible build; a committed BOC alone does not prove source identity.
