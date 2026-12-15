# Commodity Trading Implementation Plan

## Goal

Add segment-safe commodity trading to `tradingapi2`. Use internal exchange codes `NSE`, `NFO`, `NCO`, and `MCX`; `NCO` denotes NSE Commodity and is mapped to each broker's native exchange/segment pair.

## Current broker status

- Dhan publishes NSE commodities as `NSE` / segment `M`. Its current Python SDK has no NSE Commodity market-feed constant.
- 5paisa currently publishes MCX contracts but no NSE Commodity contracts in its public scrip master. Treat NCO as unsupported until the broker provides a verified mapping.

## Design rules

1. The durable broker instrument identity is `(exchange_segment, security_id)`; token-only reverse lookups are unsafe.
2. Keep a common long-symbol format. Store exchange and segment in mappings, rather than changing symbols to encode a venue.
3. Do not submit a live NCO order unless that broker's capability and the account entitlement are both confirmed.
4. Commodity sessions, holidays, freeze quantities, tick sizes, lots, and delivery/expiry constraints are independent of cash and equity F&O.

## Delivery sequence

### 1. Shared foundation

- Add NCO aliases and segment-aware reverse mappings.
- Add configurable commodity market sessions and commodity-specific risk limits.
- Add collision and market-hours tests.

### 2. Dhan read-only support

- Parse Dhan commodity master instruments (`FUTCOM`, `OPTFUT`, `FUTIDX`, `OPTIDX`) and their date-first trading symbols.
- Map NSE/M to NCO/NSE_COMM and MCX/M to MCX/MCX_COMM.
- Support master refresh, quote, and history using the resolved segment.
- Keep NSE Commodity streaming disabled until Dhan exposes a verified feed protocol/SDK mapping.

### 3. Dhan execution

- Add segment-aware order, margin, position, trade, and order-reconciliation flows.
- Validate in paper mode, then run an explicitly authorized one-contract live smoke test per supported product type.

### 4. 5paisa capability gate

- Retain MCX behavior.
- Detect NCO from the 5paisa master/API instead of assuming `Exch` and `ExchType` values.
- Once available, add NCO symbology, data, execution, margin, reconciliation, and streaming behind that verified mapping.

### 5. Operational readiness

- Validate master refreshes daily and alert on unknown segments.
- Document live smoke tests, deterministic unsupported-segment errors, monitoring, and rollback.

## Handoff checklist

1. Work on `feature/nse-commodity-trading`.
2. Make each delivery sequence a separate tested commit.
3. Preserve existing broker behavior and tests.
4. Do not use live credentials or place orders without explicit authorization.

## Acceptance criteria

- NCO and MCX contracts never collide in forward or reverse mappings.
- Dhan retains NSE Commodity instruments with correct lot and tick metadata.
- Unsupported 5paisa NCO requests fail before network/order submission.
- Historical, quote, margin, and order flows retain segment identity end to end.
- Commodity minute bars obey commodity session configuration.
