from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import duckdb

from tests.test_market_data_bootstrap import _create_source_db, _create_supplemental_pit_db


def create_research_source_fixture(source_db: Path, supplemental_db: Path) -> None:
    _create_source_db(source_db)
    _create_supplemental_pit_db(supplemental_db)


def create_minimal_ml_research_source_fixture(target_db: Path) -> None:
    conn = duckdb.connect(str(target_db))
    try:
        conn.execute(
            """
            CREATE TABLE daily_bar_pit (
                security_id VARCHAR,
                trade_date VARCHAR,
                open_adj DOUBLE,
                high_adj DOUBLE,
                low_adj DOUBLE,
                close_adj DOUBLE,
                pre_close DOUBLE,
                adj_factor DOUBLE,
                volume_shares DOUBLE,
                turnover_value_cny DOUBLE,
                turnover_rate_pct DOUBLE,
                is_st BOOLEAN
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE tradeability_state_daily (
                security_id VARCHAR,
                trade_date VARCHAR,
                is_suspended BOOLEAN,
                up_limit DOUBLE,
                down_limit DOUBLE,
                source_priority VARCHAR
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE industry_classification_pit (
                security_id VARCHAR,
                industry_schema VARCHAR,
                industry_code VARCHAR,
                industry_name VARCHAR,
                effective_at VARCHAR,
                removed_at VARCHAR
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE corporate_action_ledger (
                security_id VARCHAR,
                action_type VARCHAR,
                ex_date VARCHAR
            )
            """
        )
        conn.execute("INSERT INTO corporate_action_ledger VALUES ('000001.SZ', 'cash_dividend', '20240118')")
        conn.execute(
            """
            INSERT INTO industry_classification_pit VALUES
            ('000001.SZ', 'sw_l1', 'bank', '银行', '20240102', '20240120'),
            ('000001.SZ', 'sw_l1', 'finance', '非银金融', '20240120', NULL),
            ('000002.SZ', 'sw_l1', 'tech', '科技', '20240102', NULL)
            """
        )

        trading_days = [f"202401{day:02d}" for day in range(2, 27)]
        for idx, trade_date in enumerate(trading_days):
            for code, base_price in (("000001.SZ", 10.0), ("000002.SZ", 20.0)):
                open_adj = base_price + idx * 0.1
                high_adj = open_adj * 1.01
                low_adj = open_adj * 0.99
                close_adj = open_adj * 1.005
                pre_close = open_adj / 1.01
                is_st = code == "000002.SZ" and idx == 10
                conn.execute(
                    """
                    INSERT INTO daily_bar_pit VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        code,
                        trade_date,
                        open_adj,
                        high_adj,
                        low_adj,
                        close_adj,
                        pre_close,
                        1.01,
                        10000.0 + idx,
                        200000.0 + idx * 1000.0,
                        1.2 + idx * 0.01,
                        is_st,
                    ],
                )
                is_suspended = code == "000001.SZ" and idx == 6
                if code == "000001.SZ" and idx == 7:
                    up_limit = open_adj
                    down_limit = open_adj * 0.9
                elif code == "000002.SZ" and idx == 8:
                    up_limit = open_adj * 1.1
                    down_limit = open_adj
                else:
                    up_limit = open_adj * 1.1
                    down_limit = open_adj * 0.9
                conn.execute(
                    """
                    INSERT INTO tradeability_state_daily VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    [code, trade_date, is_suspended, up_limit, down_limit, "official"],
                )
        conn.execute(
            """
            CREATE VIEW stock_bar_normalized_daily AS
            SELECT
                d.trade_date AS trade_date,
                d.security_id AS code,
                d.open_adj AS open,
                d.high_adj AS high,
                d.low_adj AS low,
                d.close_adj AS close,
                d.pre_close * d.adj_factor AS prev_close,
                d.volume_shares AS volume,
                d.turnover_value_cny AS amount,
                d.turnover_rate_pct AS turnover_rate,
                d.is_st AS is_st,
                t.is_suspended AS is_paused,
                t.up_limit AS limit_up,
                t.down_limit AS limit_down,
                i.industry_code AS industry_code,
                i.industry_name AS industry_name
            FROM daily_bar_pit d
            LEFT JOIN tradeability_state_daily t
                ON t.security_id=d.security_id AND t.trade_date=d.trade_date
            LEFT JOIN industry_classification_pit i
                ON i.security_id=d.security_id
               AND d.trade_date >= i.effective_at
               AND (i.removed_at IS NULL OR d.trade_date < i.removed_at)
            """
        )
    finally:
        conn.close()


def create_data_quality_usability_fixture(target_db: Path) -> dict[str, str]:
    conn = duckdb.connect(str(target_db))
    try:
        conn.execute(
            """
            CREATE TABLE daily_bar_pit (
                security_id VARCHAR,
                trade_date VARCHAR,
                price_basis VARCHAR,
                open DOUBLE,
                high DOUBLE,
                low DOUBLE,
                close DOUBLE,
                pre_close DOUBLE,
                adj_factor DOUBLE
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE tradeability_state_daily (
                security_id VARCHAR,
                trade_date VARCHAR,
                is_suspended BOOLEAN,
                up_limit DOUBLE,
                down_limit DOUBLE,
                source_priority VARCHAR
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE corporate_action_exception_ledger (
                exception_id VARCHAR,
                security_id VARCHAR,
                previous_trade_date VARCHAR,
                trade_date VARCHAR,
                previous_adj_factor DOUBLE,
                current_adj_factor DOUBLE,
                factor_ratio DOUBLE,
                abs_factor_change DOUBLE,
                previous_close DOUBLE,
                pre_close DOUBLE,
                pre_close_factor_ratio DOUBLE,
                factor_pre_close_basis_diff DOUBLE,
                magnitude_bucket VARCHAR,
                severity VARCHAR,
                has_suspend_window BOOLEAN,
                triage_class VARCHAR,
                recommended_action VARCHAR,
                source_table VARCHAR
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE corporate_action_ledger (
                security_id VARCHAR,
                ex_date VARCHAR
            )
            """
        )

        trading_days: list[str] = []
        current = date(2024, 1, 2)
        while len(trading_days) < 85:
            if current.weekday() < 5:
                trading_days.append(current.strftime("%Y%m%d"))
            current += timedelta(days=1)

        code = "000001.SZ"
        for idx, trade_date in enumerate(trading_days):
            price = 10.0 + idx * 0.1
            conn.execute(
                """
                INSERT INTO daily_bar_pit VALUES (?, ?, 'unadjusted', ?, ?, ?, ?, ?, ?)
                """,
                [
                    code,
                    trade_date,
                    price,
                    price * 1.01,
                    price * 0.99,
                    price * 1.005,
                    price / 1.01,
                    1.0,
                ],
            )
            up_limit = None if idx == 20 else price * 1.1
            down_limit = None if idx == 20 else price * 0.9
            conn.execute(
                """
                INSERT INTO tradeability_state_daily VALUES (?, ?, FALSE, ?, ?, ?)
                """,
                [code, trade_date, up_limit, down_limit, "official"],
            )

        missing_industry_trade_date = trading_days[10]
        conn.execute(
            f"""
            CREATE VIEW stock_bar_normalized_daily AS
            SELECT
                trade_date,
                security_id AS code,
                CASE
                    WHEN trade_date = '{missing_industry_trade_date}' THEN 'UNKNOWN'
                    ELSE 'bank'
                END AS industry_code
            FROM daily_bar_pit
            """
        )

        jump_idx = 70
        conn.execute(
            """
            INSERT INTO corporate_action_exception_ledger VALUES (
                ?, ?, ?, ?, 1.0, 1.2, 1.2, 0.2, 16.8, 14.0, 1.2, 0.25,
                '>10pct', 'critical', FALSE, 'provider_factor_jump_without_event_evidence',
                'quarantine_security_window_from_promotion', 'test.fixture'
            )
            """,
            [
                f"{code}:{trading_days[jump_idx]}:adj_factor_exception",
                code,
                trading_days[jump_idx - 1],
                trading_days[jump_idx],
            ],
        )
        return {
            "code": code,
            "ok_trade_date": trading_days[5],
            "missing_limit_trade_date": trading_days[20],
            "missing_industry_trade_date": missing_industry_trade_date,
            "jump_trade_date": trading_days[jump_idx],
            "jump_affected_start": trading_days[jump_idx - 60],
            "jump_affected_end": trading_days[jump_idx + 10],
        }
    finally:
        conn.close()
