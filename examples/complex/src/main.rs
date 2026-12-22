//! Multi-entity `event-sorcery` example backed by PostgreSQL: an
//! order/inventory domain with one reactor watching both event streams
//! (alerts) and one reactor watching `Order` only (audit log). Placing an
//! order kicks off a durable `SendOrderConfirmation` job: the order stays
//! `PendingConfirmation` until the worker's verdict is delivered back, and
//! only then can it fill.
//!
//! Run against a fresh PostgreSQL database with:
//! `DATABASE_URL=... cargo run --manifest-path examples/complex/Cargo.toml`
//!
//! See `README.md` next to this file for PostgreSQL setup, migrations, and
//! design notes; see each module for the entity/reactor definitions and tests.

use std::env;
use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use sqlx::PgPool;

use event_sorcery::{
    DispatchError, DispatchResult, DispatchStatus, JobRuntime, PersistenceBackend, StoreBuilder,
    load_entity, worker,
};
use postgr_es::PostgresBackend;

mod audit_log;
mod inventory;
mod order;
mod stock_alert;

use audit_log::AuditLog;
use inventory::{Inventory, InventoryCommand, Sku};
use order::{Confirmer, Order, OrderCommand, OrderId, OrderStatus, SendOrderConfirmation};
use stock_alert::{LogNotifier, Notifier, StockAlert};

const LOW_WATER: u32 = 2;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let database_url = env::var("DATABASE_URL").map_err(
        |_| "DATABASE_URL must point to a PostgreSQL database (see examples/complex/README.md)",
    )?;
    let pool = PgPool::connect(&database_url).await?;
    let backend = PostgresBackend { pool: pool.clone() };

    // Apply canonical library migrations (`_sqlx_migrations`), then apply this
    // application's view-table migrations in a separate history table so the
    // two migrators never reject each other's version records.
    backend.bootstrap_persistence().await?;
    let mut app_migrator = sqlx::migrate!("./migrations");
    app_migrator.dangerous_set_table_name("_app_sqlx_migrations");
    app_migrator.run(&pool).await?;

    // One reactor instance, shared across both stores. cqrs-es dispatches
    // every event to every registered reactor for that aggregate type;
    // cloning the Arc does not duplicate StockAlert's internal state.
    let notifier: Arc<dyn Notifier> = Arc::new(LogNotifier);
    let stock_alert = Arc::new(StockAlert::new(LOW_WATER, notifier));
    let audit = Arc::new(AuditLog::new());

    // Order is Materialized = Nil -- no projection tuple in the return type.
    let runtime = JobRuntime::build(backend.clone()).await?;
    let orders = runtime
        .store::<Order>()
        .with(stock_alert.clone())
        .with(audit.clone())
        .build()
        .await?;

    // Inventory is Materialized = Table -- the auto-wired projection is
    // returned alongside the store, and our custom reactor runs next to it.
    let (inventory, inventory_projection) =
        StoreBuilder::<Inventory, _>::with_backend(backend.clone())
            .with(stock_alert.clone())
            .build()
            .await?;

    let widgets = Sku("widgets".to_string());
    let order_one = OrderId(1);
    let order_two = OrderId(2);

    inventory
        .send(
            &widgets,
            InventoryCommand::Initialize {
                item: widgets.clone(),
                on_hand: 1,
            },
        )
        .await?;
    inventory
        .send(&widgets, InventoryCommand::Restock { added: 5 })
        .await?;

    // Placing kicks off the confirmation job; the orders sit in
    // PendingConfirmation until the worker's verdicts land.
    for (id, quantity) in [(order_one, 3), (order_two, 1)] {
        orders
            .send(
                &id,
                OrderCommand::Place {
                    order: id,
                    item: widgets.clone(),
                    quantity,
                },
            )
            .await?;
    }

    // The same operation can confirm an independently imported order.
    let imported = OrderId(3);
    let confirmation = SendOrderConfirmation {
        order: imported,
        item: widgets.clone(),
        quantity: 2,
    };
    let DispatchResult::Created(dispatch) =
        runtime.dispatch(imported, confirmation.clone()).await?
    else {
        return Err("expected a new confirmation".into());
    };
    assert_eq!(dispatch.id, imported);
    assert!(matches!(
        runtime
            .dispatch(
                imported,
                SendOrderConfirmation {
                    quantity: 4,
                    ..confirmation
                }
            )
            .await,
        Err(DispatchError::Conflict)
    ));

    let monitor = worker! { SendOrderConfirmation => Confirmer }(runtime.clone());
    let worker = tokio::spawn(monitor.run());

    println!("running the confirmation worker until both orders settle...");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let one = orders.load(&order_one).await?.ok_or("order one missing")?;
        let two = orders.load(&order_two).await?.ok_or("order two missing")?;
        let independent = runtime
            .load::<SendOrderConfirmation>(&imported)
            .await?
            .ok_or("confirmation missing")?;
        assert_eq!(independent.id, dispatch.id);
        if one.status == OrderStatus::Placed
            && two.status == OrderStatus::Placed
            && independent.status == DispatchStatus::Succeeded(())
        {
            break;
        }
        if Instant::now() > deadline {
            return Err("confirmations did not settle in time".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    worker.abort();

    // Only confirmed orders can transition.
    orders.send(&order_one, OrderCommand::Fill).await?;
    inventory
        .send(&widgets, InventoryCommand::Consume { taken: 3 })
        .await?;
    orders.send(&order_two, OrderCommand::Cancel).await?;

    println!(
        "stock_alert.fills            = {}",
        stock_alert.fills.load(Ordering::SeqCst)
    );
    println!(
        "stock_alert.low_stock_alerts = {} (initial on_hand=1 was at/under the threshold)",
        stock_alert.low_stock_alerts.load(Ordering::SeqCst)
    );

    let log = audit.entries().await;
    println!("audit.entries                = {} lines", log.len());
    for line in &log {
        println!("    {line}");
    }

    let inventory_state = inventory_projection
        .load(&widgets)
        .await?
        .ok_or("widgets missing")?;
    println!(
        "inventory_projection         = {{ item: {}, on_hand: {} }}",
        inventory_state.item, inventory_state.on_hand
    );

    // Standalone helper -- useful for CLI / migration code that does not
    // hold a long-lived Store. `load_entity` replays from events; for
    // Materialized = Table entities a MaterializedView::load would be cheaper.
    let order_via_helper = load_entity::<Order>(&backend, &order_one)
        .await?
        .ok_or("order missing")?;
    println!(
        "load_entity(order_one)       = {{ item: {}, quantity: {}, status: {:?} }}",
        order_via_helper.item, order_via_helper.quantity, order_via_helper.status
    );

    // Inventory keeps CompactionPolicy::Retain so PostgreSQL projection
    // rebuilds can replay every entity from the retained event history.
    inventory_projection.rebuild_all().await?;
    let all_inventory = inventory_projection.load_all().await?;
    println!(
        "rebuild_all(Inventory)       = {} projected SKU(s)",
        all_inventory.len()
    );

    Ok(())
}
