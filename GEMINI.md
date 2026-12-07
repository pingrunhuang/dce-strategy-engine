# Project Architecture & Conventions

## Synchronization & Initialization Flow

### Two-Phase Startup Synchronization
To ensure strategies have access to accurate account balances and position data during their `on_init()` phase, the `TradingEngine` employs a mandatory two-phase synchronization sequence upon startup:

1.  **Phase 1: Account Synchronization**: The engine iterates through all active gateways and calls `query_account()`. It then waits for every gateway to return an `ACCOUNT_SYNC_DONE` event.
2.  **Phase 2: Position Synchronization**: Once all accounts are synchronized, the engine iterates through the gateways again to call `query_position()`. It waits for all gateways to return a `POSITION_SYNC_DONE` event.

Only after both phases are successfully completed does the engine trigger the strategy lifecycle methods:
- `strategy.on_init()`
- `strategy.on_start()`

### Important Implementation Details
- **StrategyManager Event Routing**: `on_account` and `on_position` events in `StrategyManager` must **NOT** be filtered by the `strategy.active` flag. Strategies need to populate their internal state (e.g., `self.long_positions`, `self.short_positions`) from these asynchronous gateway responses even before they are officially "started," particularly so that the data is available during `on_init()`.
- **CTP Flow Control**: This serialized two-phase approach is specifically designed to respect CTP (and similar) interface flow control limits, which often restrict the frequency of query requests.

## Bug Fix History (June 2026)
- **Issue**: Strategies reported 0 positions during `on_init()` despite having actual holdings in the account.
- **Cause**: 
    1. `StrategyManager` was dropping account/position updates if the strategy wasn't yet `active`.
    2. The engine only waited for position sync and did not query/wait for account sync.
- **Fix**: Implemented the Two-Phase Sync mechanism and removed the `active` check for state-updating events in `StrategyManager`.


# How to test?
- always use `uv run python -m pytest` to run pytest for testing unit tests

