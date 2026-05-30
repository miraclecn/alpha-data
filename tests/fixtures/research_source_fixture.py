from __future__ import annotations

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
