# database_v2.py — 优化版数据库模块（双表设计 + 智能快照）
#
# 表设计：
#   1. traders              - 交易员基础信息（UPSERT）
#   2. positions_current    - 当前持仓（快速查询，UPSERT 覆盖）⭐ 新增
#   3. positions_history    - 历史快照（完整记录，可清理）
#   4. trade_records        - 交易记录（增量插入）
#
# 核心改进：
#   - 双表设计：current 表快速查询当前状态，history 表保留完整历史
#   - 智能快照：支持变化检测（只保存有变化的快照）
#   - 自动清理：可设置历史数据保留期限

import sqlite3
from datetime import datetime, timedelta
from typing import List, Dict, Any, Tuple
import json


DB_NAME = "smartmoney_v2.db"

# ========== 配置参数 ==========
HISTORY_RETENTION_DAYS = 30      # 历史快照保留天数（0 = 永久保留）
MIN_SNAPSHOT_INTERVAL_SECONDS = 60  # 最小快照间隔（秒）
ENABLE_CHANGE_DETECTION = True   # 是否启用变化检测（只保存有变化的快照）


# ============================================================
# 数据库初始化
# ============================================================

def init_database():
    """创建表结构 + 索引"""
    conn = sqlite3.connect(DB_NAME)
    cur = conn.cursor()

    # ---- 表1: 交易员基础信息 ----
    cur.execute("""
    CREATE TABLE IF NOT EXISTS traders (
        top_trader_id TEXT PRIMARY KEY,
        trader_name TEXT,
        account_name TEXT,
        avatar_url TEXT,
        introduction TEXT,
        roi REAL,
        pnl REAL,
        um_margin_balance REAL,
        cm_margin_balance REAL,
        days_active INTEGER,
        max_drawdown REAL,
        win_rate REAL,
        net_transfer REAL,
        subscribers INTEGER,
        sharing_position INTEGER,
        sharing_history INTEGER,
        sharing_latest_record INTEGER,
        is_ai INTEGER,
        last_update TEXT
    )
    """)

    # ---- 表2: 当前持仓（快速查询）⭐ 新增 ----
    #   去重策略：(trader, symbol, side, entry_price, leverage) 唯一
    #   更新策略：UPSERT 覆盖（保留最新）
    cur.execute("""
    CREATE TABLE IF NOT EXISTS positions_current (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        top_trader_id TEXT NOT NULL,
        symbol TEXT NOT NULL,
        side TEXT,
        leverage INTEGER,
        entry_price REAL,
        mark_price REAL,
        position_amount REAL,
        position_value REAL,
        unrealized_pnl REAL,
        roe REAL,
        last_update TEXT NOT NULL,
        UNIQUE(top_trader_id, symbol, side, entry_price, leverage)
    )
    """)
    cur.execute("CREATE INDEX IF NOT EXISTS idx_pos_current_trader ON positions_current(top_trader_id)")

    # ---- 表3: 持仓历史快照 ----
    cur.execute("""
    CREATE TABLE IF NOT EXISTS positions_history (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        top_trader_id TEXT NOT NULL,
        snapshot_time TEXT NOT NULL,
        symbol TEXT NOT NULL,
        side TEXT,
        leverage INTEGER,
        entry_price REAL,
        mark_price REAL,
        position_amount REAL,
        position_value REAL,
        unrealized_pnl REAL,
        roe REAL,
        UNIQUE(top_trader_id, snapshot_time, symbol, side, entry_price, leverage)
    )
    """)
    cur.execute("CREATE INDEX IF NOT EXISTS idx_pos_history_trader ON positions_history(top_trader_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_pos_history_time ON positions_history(snapshot_time)")

    # ---- 表4: 交易记录 ----
    cur.execute("""
    CREATE TABLE IF NOT EXISTS trade_records (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        top_trader_id TEXT NOT NULL,
        symbol TEXT NOT NULL,
        side TEXT,
        price REAL,
        amount REAL,
        timestamp INTEGER,
        trade_time TEXT,
        UNIQUE(top_trader_id, symbol, timestamp, side, price, amount)
    )
    """)
    cur.execute("CREATE INDEX IF NOT EXISTS idx_trade_trader ON trade_records(top_trader_id)")
    cur.execute("CREATE INDEX IF NOT EXISTS idx_trade_time ON trade_records(trade_time)")

    conn.commit()
    conn.close()
    print("✅ 数据库初始化完成（优化版 v2）")


# ============================================================
# 表1: 交易员基础信息 - UPSERT
# ============================================================

def upsert_trader(trader: Dict[str, Any]):
    """插入或更新交易员基础信息"""
    conn = sqlite3.connect(DB_NAME)
    cur = conn.cursor()

    cur.execute("""
    INSERT OR REPLACE INTO traders (
        top_trader_id, trader_name, account_name, avatar_url, introduction,
        roi, pnl, um_margin_balance, cm_margin_balance,
        days_active, max_drawdown, win_rate, net_transfer,
        subscribers, sharing_position, sharing_history,
        sharing_latest_record, is_ai, last_update
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        trader.get("top_trader_id"),
        trader.get("trader_name"),
        trader.get("account_name"),
        trader.get("avatar_url"),
        trader.get("introduction"),
        trader.get("roi"),
        trader.get("pnl"),
        trader.get("um_margin_balance"),
        trader.get("cm_margin_balance"),
        trader.get("days_active"),
        trader.get("max_drawdown"),
        trader.get("win_rate"),
        trader.get("net_transfer"),
        trader.get("subscribers"),
        trader.get("sharing_position"),
        trader.get("sharing_history"),
        trader.get("sharing_latest_record"),
        trader.get("is_ai"),
        trader.get("last_update")
    ))

    conn.commit()
    conn.close()


# ============================================================
# 辅助函数：持仓变化检测
# ============================================================

def _positions_changed(old_positions: List[Dict], new_positions: List[Dict]) -> bool:
    """
    检测持仓是否发生变化
    返回 True = 有变化，需要保存快照
    """
    # 转换为可比较的格式（只比较关键字段）
    def normalize(pos_list):
        return sorted([
            (p['symbol'], p.get('positionSide'), 
             round(float(p.get('entryPrice', 0)), 2),
             round(float(p.get('positionAmount', 0)), 4))
            for p in pos_list
        ])
    
    old_norm = normalize(old_positions) if old_positions else []
    new_norm = normalize(new_positions) if new_positions else []
    
    return old_norm != new_norm


def _get_last_snapshot_time(top_trader_id: str) -> str | None:
    """获取上次快照时间"""
    conn = sqlite3.connect(DB_NAME)
    cur = conn.cursor()
    
    result = cur.execute("""
    SELECT MAX(snapshot_time) FROM positions_history
    WHERE top_trader_id = ?
    """, (top_trader_id,)).fetchone()
    
    conn.close()
    return result[0] if result else None


def _get_last_positions(top_trader_id: str) -> List[Dict]:
    """获取上次持仓数据（用于变化检测）"""
    conn = sqlite3.connect(DB_NAME)
    cur = conn.cursor()
    
    last_time = _get_last_snapshot_time(top_trader_id)
    if not last_time:
        conn.close()
        return []
    
    rows = cur.execute("""
    SELECT symbol, side, entry_price, position_amount
    FROM positions_history
    WHERE top_trader_id = ? AND snapshot_time = ?
    """, (top_trader_id, last_time)).fetchall()
    
    conn.close()
    
    return [
        {
            'symbol': r[0],
            'positionSide': r[1],
            'entryPrice': r[2],
            'positionAmount': r[3]
        }
        for r in rows
    ]


# ============================================================
# 表2 + 表3: 持仓数据 - 双表插入
# ============================================================

def insert_positions(top_trader_id: str, positions: List[Dict[str, Any]]) -> Tuple[int, int, bool]:
    """
    批量插入持仓数据（双表设计）
    
    返回: (current_updated, history_inserted, snapshot_saved)
    """
    if not positions:
        print("⚠️  持仓列表为空，跳过入库")
        return 0, 0, False

    conn = sqlite3.connect(DB_NAME)
    cur = conn.cursor()

    snapshot_time = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    
    # ========== 检查1: 时间间隔控制 ==========
    last_snapshot_time = _get_last_snapshot_time(top_trader_id)
    if last_snapshot_time and MIN_SNAPSHOT_INTERVAL_SECONDS > 0:
        last_dt = datetime.strptime(last_snapshot_time, "%Y-%m-%d %H:%M:%S")
        now_dt = datetime.strptime(snapshot_time, "%Y-%m-%d %H:%M:%S")
        
        if (now_dt - last_dt).total_seconds() < MIN_SNAPSHOT_INTERVAL_SECONDS:
            print(f"⏸️  快照间隔过短（{(now_dt - last_dt).total_seconds()}秒 < {MIN_SNAPSHOT_INTERVAL_SECONDS}秒），跳过历史快照")
            save_history = False
        else:
            save_history = True
    else:
        save_history = True
    
    # ========== 检查2: 变化检测 ==========
    if ENABLE_CHANGE_DETECTION and save_history:
        old_positions = _get_last_positions(top_trader_id)
        if not _positions_changed(old_positions, positions):
            print("📊 持仓无变化，跳过历史快照（仅更新 current 表）")
            save_history = False

    # ========== 写入 positions_current 表（UPSERT）==========
    current_updated = 0
    for pos in positions:
        cur.execute("""
        INSERT OR REPLACE INTO positions_current (
            top_trader_id, symbol, side, leverage, entry_price,
            mark_price, position_amount, position_value, unrealized_pnl, roe,
            last_update
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            top_trader_id,
            pos.get("symbol"),
            pos.get("positionSide"),
            pos.get("leverage"),
            float(pos.get("entryPrice", 0)),
            float(pos.get("markPrice", 0)),
            float(pos.get("positionAmount", 0)),
            float(pos.get("positionValue", 0)),
            float(pos.get("unrealizedProfit", 0)),
            float(pos.get("roe", 0)),
            snapshot_time
        ))
        current_updated += 1

    # ========== 写入 positions_history 表（可选）==========
    history_inserted = 0
    if save_history:
        for pos in positions:
            try:
                cur.execute("""
                INSERT INTO positions_history (
                    top_trader_id, snapshot_time, symbol, side, leverage,
                    entry_price, mark_price, position_amount, position_value,
                    unrealized_pnl, roe
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    top_trader_id,
                    snapshot_time,
                    pos.get("symbol"),
                    pos.get("positionSide"),
                    pos.get("leverage"),
                    float(pos.get("entryPrice", 0)),
                    float(pos.get("markPrice", 0)),
                    float(pos.get("positionAmount", 0)),
                    float(pos.get("positionValue", 0)),
                    float(pos.get("unrealizedProfit", 0)),
                    float(pos.get("roe", 0))
                ))
                history_inserted += 1
            except sqlite3.IntegrityError:
                pass  # 重复则跳过

    conn.commit()
    conn.close()

    print(f"📦 持仓入库完成：current 更新 {current_updated} 条"
          + (f"，history 新增 {history_inserted} 条" if save_history else ""))
    
    return current_updated, history_inserted, save_history


# ============================================================
# 表4: 交易记录 - 批量插入去重
# ============================================================

def insert_trade_records(top_trader_id: str, records: List[Dict[str, Any]]):
    """批量插入交易记录（去重）"""
    if not records:
        print("⚠️  交易记录列表为空，跳过入库")
        return

    conn = sqlite3.connect(DB_NAME)
    cur = conn.cursor()

    inserted = 0
    skipped = 0

    for rec in records:
        timestamp = rec.get("time")
        if timestamp:
            trade_time = datetime.utcfromtimestamp(timestamp / 1000).strftime("%Y-%m-%d %H:%M:%S")
        else:
            trade_time = None

        try:
            cur.execute("""
            INSERT INTO trade_records (
                top_trader_id, symbol, side, price, amount, timestamp, trade_time
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """, (
                top_trader_id,
                rec.get("symbol"),
                rec.get("side"),
                float(rec.get("price", 0)),
                float(rec.get("amount", 0)),
                timestamp,
                trade_time
            ))
            inserted += 1
        except sqlite3.IntegrityError:
            skipped += 1

    conn.commit()
    conn.close()
    print(f"📜 交易记录入库完成：新增 {inserted} 条，跳过重复 {skipped} 条")


# ============================================================
# 维护功能：清理旧数据
# ============================================================

def cleanup_old_history():
    """清理超过保留期限的历史快照"""
    if HISTORY_RETENTION_DAYS <= 0:
        return  # 0 = 永久保留
    
    conn = sqlite3.connect(DB_NAME)
    cur = conn.cursor()
    
    cutoff_date = (datetime.utcnow() - timedelta(days=HISTORY_RETENTION_DAYS)).strftime("%Y-%m-%d %H:%M:%S")
    
    result = cur.execute("""
    DELETE FROM positions_history
    WHERE snapshot_time < ?
    """, (cutoff_date,))
    
    deleted_count = result.rowcount
    conn.commit()
    conn.close()
    
    if deleted_count > 0:
        print(f"🗑️  清理历史快照：删除 {deleted_count} 条（{HISTORY_RETENTION_DAYS} 天前）")


# ============================================================
# 查询统计
# ============================================================

def get_database_stats():
    """打印数据库统计信息"""
    conn = sqlite3.connect(DB_NAME)
    cur = conn.cursor()

    trader_count = cur.execute("SELECT COUNT(*) FROM traders").fetchone()[0]
    current_count = cur.execute("SELECT COUNT(*) FROM positions_current").fetchone()[0]
    history_count = cur.execute("SELECT COUNT(*) FROM positions_history").fetchone()[0]
    trade_count = cur.execute("SELECT COUNT(*) FROM trade_records").fetchone()[0]

    conn.close()

    print("\n" + "=" * 60)
    print("📊 数据库统计（优化版 v2）")
    print("=" * 60)
    print(f"  交易员数量: {trader_count}")
    print(f"  当前持仓数: {current_count}  ← 实时查询用")
    print(f"  历史快照数: {history_count}  ← 趋势分析用")
    print(f"  交易记录数: {trade_count}")
    print("=" * 60 + "\n")


def get_current_positions(top_trader_id: str) -> List[Dict]:
    """快速查询当前持仓"""
    conn = sqlite3.connect(DB_NAME)
    cur = conn.cursor()
    
    rows = cur.execute("""
    SELECT symbol, side, leverage, entry_price, position_amount, 
           unrealized_pnl, roe, last_update
    FROM positions_current
    WHERE top_trader_id = ?
    """, (top_trader_id,)).fetchall()
    
    conn.close()
    
    return [
        {
            'symbol': r[0],
            'side': r[1],
            'leverage': r[2],
            'entry_price': r[3],
            'position_amount': r[4],
            'unrealized_pnl': r[5],
            'roe': r[6],
            'last_update': r[7]
        }
        for r in rows
    ]
