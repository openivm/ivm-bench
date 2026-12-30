"""Validation shared by experiment inputs and runtime configuration."""

from decimal import Decimal, InvalidOperation


def refresh_batch_count(repeated_refresh: bool, refresh_count: int = 20, legacy_batch_count: int = 3) -> int:
    return int(refresh_count) + 1 if repeated_refresh else legacy_batch_count


def validate_legacy_batch_count(value) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= 3:
        raise ValueError("legacy_batch_count must be an integer from 1 to 3")
    return value


def refresh_env(config):
    return {
        "REPEATED_REFRESH": "1" if config.repeated_refresh else "0",
        "TPCDI_WORKLOAD": config.workload,
        "REFRESH_COUNT": str(config.refresh_count),
        "REFRESH_PCT": str(config.refresh_pct),
        "REFRESH_RATES": ",".join(map(str, config.refresh_rates)),
        "REFRESH_HORIZON": str(config.refresh_horizon),
    }


def validate_refresh(config):
    if config.workload not in {"standard", "databricks", "databricks-dense"}:
        raise ValueError("workload must be standard, databricks, or databricks-dense")
    if config.workload == "databricks-dense" and not config.repeated_refresh:
        raise ValueError("databricks-dense requires repeated refreshes")
    try:
        count = int(config.refresh_count)
        if isinstance(config.refresh_count, bool) or count != Decimal(str(config.refresh_count)):
            raise ValueError
        pct = Decimal(str(config.refresh_pct))
        if not pct.is_finite() or pct <= 0:
            raise ValueError
    except (ValueError, InvalidOperation, OverflowError) as exc:
        raise ValueError("refresh_count must be an integer >= 1; refresh_pct must be finite and > 0") from exc
    if count < 1:
        raise ValueError("refresh_count must be an integer >= 1")
    config.refresh_count = count
    if type(config.refresh_horizon) is not int or not 2 <= config.refresh_horizon <= 1200:
        raise ValueError("refresh_horizon must be an integer between 2 and 1200")
    if not config.repeated_refresh and config.refresh_horizon != 2:
        raise ValueError("refresh_horizon requires repeated refreshes")
    rates = config.refresh_rates
    try:
        if not isinstance(rates, (list, tuple)) or any(isinstance(rate, bool) for rate in rates):
            raise ValueError
        rates = sorted(Decimal(str(rate)) for rate in rates)
        if any(not rate.is_finite() or rate <= 0 for rate in rates):
            raise ValueError
        if rates and (not config.repeated_refresh or pct not in rates or len(set(rates)) != len(rates)):
            raise ValueError
    except (ValueError, InvalidOperation) as exc:
        raise ValueError("refresh_rates requires repeated refreshes with distinct positive percentages, including refresh_pct") from exc
    config.refresh_pct = format(pct.normalize(), "f")
    config.refresh_rates = tuple(format(rate.normalize(), "f") for rate in rates)
    if config.repeated_refresh:
        if any(Decimal(str(getattr(config, field))) != 0 for field in (
            "batch_2_update_pct", "batch_2_delete_pct", "batch_3_update_pct", "batch_3_delete_pct",
        )):
            raise ValueError("repeated refresh is insert-only; mutation percentages must be zero")
        if hasattr(config, "feature_flags") and (
            config.feature_flags.compiler_bench or config.feature_flags.cost_model_bench
        ):
            raise ValueError("repeated refresh cannot be combined with compiler/cost model benchmarks")
        config.batch_1_pct = "100"
        # The existing dbt adapters use this flag to interpret trade CDC events.
        config.batch_2_days = 0 if config.workload == "standard" else 1
