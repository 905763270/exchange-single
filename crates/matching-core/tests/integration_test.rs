//! 集成测试：撮合引擎 + 账户结算 端到端验证
//!
//! 覆盖场景：限价单交叉成交、部分成交、撤单、IOC、多笔连续成交、结算正确性

use account::{AccountShard, FreezeToken};
use domain::{
    CancelOrder, Command, Event, PriceTicks, QtyLots, Seq, Sequenced, Side, SubmitOrder,
    TimeInForce,
};
use matching_core::MatchingCore;

// ---------------------------------------------------------------------------
// 辅助函数
// ---------------------------------------------------------------------------

fn seq_cmd(seq: Seq, inner: Command) -> Sequenced<Command> {
    Sequenced { seq, inner }
}

fn buy(
    order_id: u64,
    account_id: u64,
    price_ticks: PriceTicks,
    qty_lots: QtyLots,
    tif: TimeInForce,
) -> Sequenced<Command> {
    seq_cmd(
        order_id,
        Command::Submit(SubmitOrder {
            account_id,
            order_id,
            symbol: "BTCUSDT".into(),
            side: Side::Buy,
            tif,
            price_ticks,
            qty_lots,
        }),
    )
}

fn sell(
    order_id: u64,
    account_id: u64,
    price_ticks: PriceTicks,
    qty_lots: QtyLots,
    tif: TimeInForce,
) -> Sequenced<Command> {
    seq_cmd(
        order_id,
        Command::Submit(SubmitOrder {
            account_id,
            order_id,
            symbol: "BTCUSDT".into(),
            side: Side::Sell,
            tif,
            price_ticks,
            qty_lots,
        }),
    )
}

fn cancel(order_id: u64, account_id: u64) -> Sequenced<Command> {
    seq_cmd(
        100 + order_id, // 用较大的 seq 避免和下单冲突
        Command::Cancel(CancelOrder {
            account_id,
            order_id,
            symbol: "BTCUSDT".into(),
        }),
    )
}

/// 辅助：从事件列表中提取 Trade 事件
fn find_trades(events: &[Event]) -> Vec<&Event> {
    events
        .iter()
        .filter(|e| matches!(e, Event::Trade { .. }))
        .collect()
}

/// 辅助：从事件列表中提取 Open 事件
fn find_open(events: &[Event]) -> Vec<(&Event, QtyLots)> {
    events
        .iter()
        .filter_map(|e| {
            if let Event::Open { remaining, .. } = e {
                Some((e, *remaining))
            } else {
                None
            }
        })
        .collect()
}

// ---------------------------------------------------------------------------
// 测试 1: 卖单先挂，买单交叉完全成交
// ---------------------------------------------------------------------------

#[test]
fn sell_then_buy_full_cross_settles_correctly() {
    let mut core = MatchingCore::new("BTCUSDT", 16);
    let mut accounts = AccountShard::default();

    // 账户 10 有足够 base 卖，账户 20 有足够 cash 买
    accounts.accounts.entry(10).or_default().base_free = 1000;
    accounts.accounts.entry(20).or_default().cash_free = 1_000_000_000;

    // Step 1: 账户 10 挂卖单 sell@100 qty=5
    let order = SubmitOrder {
        account_id: 10,
        order_id: 1,
        symbol: "BTCUSDT".into(),
        side: Side::Sell,
        tif: TimeInForce::Gtc,
        price_ticks: 100,
        qty_lots: 5,
    };
    let freeze = accounts.try_pre_freeze(&order).expect("freeze sell");
    assert_eq!(freeze.base_delta, 5);
    assert_eq!(accounts.accounts[&10].base_free, 995);
    assert_eq!(accounts.accounts[&10].base_frozen, 5);

    let events1 = core.apply(sell(1, 10, 100, 5, TimeInForce::Gtc));
    // 应产生 Accepted + Open
    assert!(events1.iter().any(|e| matches!(e, Event::Accepted { .. })));
    assert!(events1.iter().any(|e| matches!(e, Event::Open { .. })));
    assert_eq!(core.book.best_ask(), Some(100));

    // Step 2: 账户 20 挂买单 buy@110 qty=5（交叉，完全成交）
    let order2 = SubmitOrder {
        account_id: 20,
        order_id: 2,
        symbol: "BTCUSDT".into(),
        side: Side::Buy,
        tif: TimeInForce::Gtc,
        price_ticks: 110,
        qty_lots: 5,
    };
    let freeze2 = accounts.try_pre_freeze(&order2).expect("freeze buy");
    assert_eq!(freeze2.cash_delta, 550); // 110*5（按下单价冻结）

    let events2 = core.apply(buy(2, 20, 110, 5, TimeInForce::Gtc));
    let trades = find_trades(&events2);
    assert_eq!(trades.len(), 1, "应有一笔成交");
    if let Event::Trade {
        maker_order_id,
        taker_order_id,
        maker_account_id,
        taker_account_id,
        maker_side,
        price_ticks,
        qty_lots,
        ..
    } = trades[0]
    {
        assert_eq!(*maker_order_id, 1);
        assert_eq!(*taker_order_id, 2);
        assert_eq!(*maker_account_id, 10);
        assert_eq!(*taker_account_id, 20);
        assert_eq!(*maker_side, Side::Sell);
        assert_eq!(*price_ticks, 100); // 成交价=maker挂单价
        assert_eq!(*qty_lots, 5);
    }

    // Step 3: 结算（按成交价 100，买方冻结 550 只用了 500，差额 50 仍需解冻）
    accounts.settle_trade(10, 20, Side::Sell, 100, 5);
    // 解冻买方多冻的 50
    accounts.rollback(&FreezeToken {
        account_id: 20,
        cash_delta: 50,
        base_delta: 0,
        price_ticks: 110,
        side: Side::Buy,
        tif: TimeInForce::Gtc,
        original_qty: 5,
    });

    // 账户 10（卖方）: base_frozen 减少 5，收到 cash=500
    assert_eq!(accounts.accounts[&10].base_free, 995);
    assert_eq!(accounts.accounts[&10].base_frozen, 0);
    assert_eq!(accounts.accounts[&10].cash_free, 500);
    // 账户 20（买方）: cash_frozen 减少 550（500结算+50解冻），收到 base=5
    assert_eq!(accounts.accounts[&20].cash_frozen, 0);
    assert_eq!(accounts.accounts[&20].base_free, 5);

    // 订单簿清空
    assert_eq!(core.book.best_ask(), None);
}

// ---------------------------------------------------------------------------
// 测试 2: 部分成交，剩余挂单
// ---------------------------------------------------------------------------

#[test]
fn partial_fill_rests_remaining_and_settles_partial() {
    let mut core = MatchingCore::new("BTCUSDT", 16);
    let mut accounts = AccountShard::default();

    accounts.accounts.entry(10).or_default().base_free = 1000;
    accounts.accounts.entry(20).or_default().cash_free = 1_000_000_000;

    // 账户 10 挂 sell@100 qty=10
    accounts
        .try_pre_freeze(&SubmitOrder {
            account_id: 10,
            order_id: 1,
            symbol: "".into(),
            side: Side::Sell,
            tif: TimeInForce::Gtc,
            price_ticks: 100,
            qty_lots: 10,
        })
        .unwrap();
    core.apply(sell(1, 10, 100, 10, TimeInForce::Gtc));

    // 账户 20 挂 buy@110 qty=4（只买4个，不足10个）
    accounts
        .try_pre_freeze(&SubmitOrder {
            account_id: 20,
            order_id: 2,
            symbol: "".into(),
            side: Side::Buy,
            tif: TimeInForce::Gtc,
            price_ticks: 110,
            qty_lots: 4,
        })
        .unwrap();
    let events = core.apply(buy(2, 20, 110, 4, TimeInForce::Gtc));

    // 有一笔成交 qty=4，没有 Open（买方完全成交）
    let trades = find_trades(&events);
    assert_eq!(trades.len(), 1);
    if let Event::Trade { qty_lots, .. } = trades[0] {
        assert_eq!(*qty_lots, 4);
    }
    assert!(find_open(&events).is_empty());

    // 结算部分成交
    accounts.settle_trade(10, 20, Side::Sell, 100, 4);
    assert_eq!(accounts.accounts[&10].base_frozen, 6); // 10-4 仍冻结
    assert_eq!(accounts.accounts[&10].cash_free, 400); // 收到 100*4
    assert_eq!(accounts.accounts[&20].base_free, 4); // 获得 4 base

    // 卖单仍有剩余
    assert_eq!(core.book.best_ask(), Some(100));
}

// ---------------------------------------------------------------------------
// 测试 3: IOC 不成交直接丢弃
// ---------------------------------------------------------------------------

#[test]
fn ioc_order_without_fill_is_discarded() {
    let mut core = MatchingCore::new("BTCUSDT", 16);

    // 空簿 IOC 买单
    let events = core.apply(buy(1, 1, 100, 5, TimeInForce::Ioc));

    // 只有 Accepted，无 Trade 无 Open
    assert!(events.iter().any(|e| matches!(e, Event::Accepted { .. })));
    assert!(find_trades(&events).is_empty());
    assert!(find_open(&events).is_empty());
    assert_eq!(core.book.best_bid(), None);
}

// ---------------------------------------------------------------------------
// 测试 4: 撤单
// ---------------------------------------------------------------------------

#[test]
fn cancel_resting_order_removes_and_rolls_back() {
    let mut core = MatchingCore::new("BTCUSDT", 16);
    let mut accounts = AccountShard::default();

    accounts.accounts.entry(1).or_default().cash_free = 100_000;

    // 挂买单
    let order = SubmitOrder {
        account_id: 1,
        order_id: 10,
        symbol: "".into(),
        side: Side::Buy,
        tif: TimeInForce::Gtc,
        price_ticks: 100,
        qty_lots: 7,
    };
    let token = accounts.try_pre_freeze(&order).unwrap();
    core.apply(buy(10, 1, 100, 7, TimeInForce::Gtc));
    assert!(core.book.id_index.contains_key(&10));

    // 撤单
    let events = core.apply(cancel(10, 1));
    assert!(
        events
            .iter()
            .any(|e| matches!(e, Event::Canceled { order_id: 10, .. }))
    );
    assert!(!core.book.id_index.contains_key(&10));

    // rollback 解冻
    accounts.rollback(&token);
    assert_eq!(accounts.accounts[&1].cash_frozen, 0);
    assert_eq!(accounts.accounts[&1].cash_free, 100_000);
}

// ---------------------------------------------------------------------------
// 测试 5: 多笔连续成交（扫盘），验证 FIFO 顺序
// ---------------------------------------------------------------------------

#[test]
fn sweep_multiple_levels_fifo_priority() {
    let mut core = MatchingCore::new("BTCUSDT", 16);
    let mut accounts = AccountShard::default();

    // 三个卖单：
    // #1 sell@100 qty=5 (最早)
    // #2 sell@100 qty=3
    // #3 sell@105 qty=10
    for (id, px, qty) in [(1, 100, 5), (2, 100, 3), (3, 105, 10)] {
        accounts.accounts.entry(id).or_default().base_free = 1000;
        accounts
            .try_pre_freeze(&SubmitOrder {
                account_id: id,
                order_id: id,
                symbol: "".into(),
                side: Side::Sell,
                tif: TimeInForce::Gtc,
                price_ticks: px,
                qty_lots: qty,
            })
            .unwrap();
        core.apply(sell(id, id, px, qty, TimeInForce::Gtc));
    }

    accounts.accounts.entry(100).or_default().cash_free = 1_000_000_000;
    accounts
        .try_pre_freeze(&SubmitOrder {
            account_id: 100,
            order_id: 100,
            symbol: "".into(),
            side: Side::Buy,
            tif: TimeInForce::Ioc,
            price_ticks: 110,
            qty_lots: 12,
        })
        .unwrap();

    // 买入 12@110 IOC，应扫:
    // #1: 5@100, #2: 3@100, #3: 4@105（剩余6）
    let events = core.apply(buy(100, 100, 110, 12, TimeInForce::Ioc));
    let trades = find_trades(&events);

    assert_eq!(trades.len(), 3);
    // 按 FIFO 顺序验证
    if let Event::Trade {
        maker_order_id,
        qty_lots,
        price_ticks,
        ..
    } = trades[0]
    {
        assert_eq!(*maker_order_id, 1);
        assert_eq!(*qty_lots, 5);
        assert_eq!(*price_ticks, 100);
    }
    if let Event::Trade {
        maker_order_id,
        qty_lots,
        price_ticks,
        ..
    } = trades[1]
    {
        assert_eq!(*maker_order_id, 2);
        assert_eq!(*qty_lots, 3);
        assert_eq!(*price_ticks, 100);
    }
    if let Event::Trade {
        maker_order_id,
        qty_lots,
        price_ticks,
        ..
    } = trades[2]
    {
        assert_eq!(*maker_order_id, 3);
        assert_eq!(*qty_lots, 4);
        assert_eq!(*price_ticks, 105);
    }

    // 卖单 #3 剩余 6
    assert_eq!(core.book.best_ask(), Some(105));

    // 结算所有成交
    accounts.settle_trade(1, 100, Side::Sell, 100, 5);
    accounts.settle_trade(2, 100, Side::Sell, 100, 3);
    accounts.settle_trade(3, 100, Side::Sell, 105, 4);

    // 买方(#100)获得 5+3+4=12 base
    assert_eq!(accounts.accounts[&100].base_free, 12);
    // 卖1收到 500, 卖2收到 300, 卖3收到 420
    assert_eq!(accounts.accounts[&1].cash_free, 500);
    assert_eq!(accounts.accounts[&2].cash_free, 300);
    assert_eq!(accounts.accounts[&3].cash_free, 420);
}

// ---------------------------------------------------------------------------
// 测试 6: 风控拒绝（余额不足）
// ---------------------------------------------------------------------------

#[test]
fn insufficient_balance_rejects_order() {
    let mut accounts = AccountShard::default();
    // 账户 1 只有 10 cash，买单需要 100*5=500
    accounts.accounts.entry(1).or_default().cash_free = 10;

    let order = SubmitOrder {
        account_id: 1,
        order_id: 1,
        symbol: "".into(),
        side: Side::Buy,
        tif: TimeInForce::Gtc,
        price_ticks: 100,
        qty_lots: 5,
    };
    let result = accounts.try_pre_freeze(&order);
    assert!(result.is_err());
    assert_eq!(result.unwrap_err(), "insufficient_cash");
}

// ---------------------------------------------------------------------------
// 测试 7: 自成交跳过结算
// ---------------------------------------------------------------------------

#[test]
fn self_trade_is_skipped_in_settlement() {
    let mut accounts = AccountShard::default();
    accounts.accounts.entry(1).or_default().cash_free = 100_000;
    accounts.accounts.entry(1).or_default().base_free = 1000;

    // 同一账户既是 maker 又是 taker → settle_trade 直接 return
    accounts.settle_trade(1, 1, Side::Sell, 100, 5);

    // 余额不变
    assert_eq!(accounts.accounts[&1].cash_free, 100_000);
    assert_eq!(accounts.accounts[&1].base_free, 1000);
}

// ---------------------------------------------------------------------------
// 测试 8: 快照保存与加载
// ---------------------------------------------------------------------------

#[test]
fn snapshot_save_and_load_preserves_orders() {
    use matching_core::{load_latest_snapshot, save_snapshot};
    use orderbook::OrderBook;
    use std::path::PathBuf;

    let dir = PathBuf::from("/tmp/test_snapshot");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // 创建订单簿并挂入订单
    let mut book = OrderBook::with_capacity(16);
    book.insert_resting(SubmitOrder {
        account_id: 1,
        order_id: 10,
        symbol: "BTCUSDT".into(),
        side: Side::Buy,
        tif: TimeInForce::Gtc,
        price_ticks: 100,
        qty_lots: 5,
    });
    book.insert_resting(SubmitOrder {
        account_id: 2,
        order_id: 20,
        symbol: "BTCUSDT".into(),
        side: Side::Sell,
        tif: TimeInForce::Gtc,
        price_ticks: 105,
        qty_lots: 3,
    });

    // 保存快照
    save_snapshot(&book, 42, &dir, None).unwrap();

    // 加载快照
    let next_seq = load_latest_snapshot(&dir).expect("should load snapshot");
    assert_eq!(next_seq, 43);

    // 从快照重建订单簿
    let files: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .collect();
    let snap_path = &files[0].path();
    let json = std::fs::read_to_string(snap_path).unwrap();
    let snap: domain::Snapshot = serde_json::from_str(&json).unwrap();
    let book2 = OrderBook::from_snapshot(&snap, 16);

    assert_eq!(book2.best_bid(), Some(100));
    assert_eq!(book2.best_ask(), Some(105));
    assert!(book2.id_index.contains_key(&10));
    assert!(book2.id_index.contains_key(&20));

    let _ = std::fs::remove_dir_all(&dir);
}
