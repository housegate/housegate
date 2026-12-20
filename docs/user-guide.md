# User guide of the Sentio Network: where it is now

HouseGate is the base proxy: a server in front of ClickHouse, and an agent that signs the queries of
`clickhouse-client` and forwards them. This repository no longer contains the storage-integrity
module or the presets of the Sentio Network. `v0.40.0` is the last release of `housegate` that has
them.

The guide that was on this page, from a fresh key to a safe read on the Sentio Network, belongs to
the Sentio distribution, `sentio-housegate`:

- The current guide is `docs/user-guide.md` of
  [`github.com/sentioxyz/sentio-network`](https://github.com/sentioxyz/sentio-network).
- The guide as it was released with `v0.40.0` is
  [here](https://github.com/housegate/housegate/blob/v0.40.0/docs/user-guide.md). It fits the
  `housegate` binary and image of that release.

A `housegate` release after `v0.40.0` refuses a storage-integrity setting (`storage_integrity`,
`lthash`, the `-si` flags, the `HOUSEGATE_SI` variables) and a network name, and says so at start.
To run a plain agent or server, see the [README](../README.md).

Released binaries print links into this page. The sections below keep those links alive.

<a id="funding-an-account"></a>

## Funding an account

A statement was refused with `INSUFFICIENT_BALANCE`: the paying account has no balance in the
network's Billing contract, or no usage credit for the current epoch. How to fund the balance and
set the credit:
[Funding an account](https://github.com/housegate/housegate/blob/v0.40.0/docs/user-guide.md#funding-an-account)
in the guide of `v0.40.0`.

<a id="usage-credit"></a>

## Usage credit

How much each indexer may charge an account in an epoch, and how to set it:
[Usage credit](https://github.com/housegate/housegate/blob/v0.40.0/docs/user-guide.md#usage-credit)
in the guide of `v0.40.0`.

<a id="operator-keys"></a>

## Operator keys

A statement was refused with `UNAUTHORIZED_SIGNER`: the key that signed is not an operator of the
account that pays. How the owner adds an operator:
[Operator keys](https://github.com/housegate/housegate/blob/v0.40.0/docs/user-guide.md#operator-keys)
in the guide of `v0.40.0`.
