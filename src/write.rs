//! BLE write with MTU chunking.

use crate::adapter::get_central_adapter;
use crate::c_utils::try_to_peripheral_id;
use crate::connect::{connected_peripheral, find_peripheral, get_mtu};
use crate::runtime::spawn_any;
use btleplug::api::{CharPropFlags, Characteristic, Peripheral as _, WriteType};
use btleplug::platform::{Adapter, PeripheralId};
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Weak},
};
use uuid::Uuid;

lazy_static::lazy_static! {
  static ref WRITE_GATES: parking_lot::Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>> =
    parking_lot::Mutex::new(HashMap::new());
}

async fn serialized_write<T>(id: &str, operation: impl Future<Output = T>) -> T {
    let gate = {
        let mut gates = WRITE_GATES.lock();
        gates.retain(|_, gate| gate.strong_count() > 0);
        match gates.get(id).and_then(Weak::upgrade) {
            Some(gate) => gate,
            None => {
                let gate = Arc::new(tokio::sync::Mutex::new(()));
                gates.insert(id.to_owned(), Arc::downgrade(&gate));
                gate
            }
        }
    };
    // Hold the gate for the complete protocol frame, not each ATT fragment.
    // Waiting for a command response happens after this transport call returns.
    let _guard = gate.lock().await;
    operation.await
}

fn select_write_characteristic<'a>(
    characteristics: impl Iterator<Item = &'a Characteristic> + Clone,
    service_uuids: &[Uuid],
    without_response: bool,
) -> Option<(&'a Characteristic, WriteType)> {
    let requested = if without_response {
        (
            CharPropFlags::WRITE_WITHOUT_RESPONSE,
            WriteType::WithoutResponse,
        )
    } else {
        (CharPropFlags::WRITE, WriteType::WithResponse)
    };
    let fallback = if without_response {
        (CharPropFlags::WRITE, WriteType::WithResponse)
    } else {
        (
            CharPropFlags::WRITE_WITHOUT_RESPONSE,
            WriteType::WithoutResponse,
        )
    };

    [requested, fallback]
        .into_iter()
        .find_map(|(property, write_type)| {
            characteristics
                .clone()
                .find(|characteristic| {
                    service_uuids.contains(&characteristic.service_uuid)
                        && characteristic.properties.contains(property)
                })
                .map(|characteristic| (characteristic, write_type))
        })
}

/// Write data to a BLE peripheral, splitting into MTU-sized chunks.
fn payload_limit(configured: usize, negotiated: u16) -> usize {
    // Reserve the ATT opcode and handle. Attribute values are at most 512 bytes.
    (configured.min(usize::from(negotiated)).max(23) - 3).min(512)
}

pub async fn perform_write_value(
    central: &Adapter,
    id: &PeripheralId,
    data: &[u8],
    without_response: bool,
    service_uuids: &[Uuid],
) -> Result<(), anyhow::Error> {
    serialized_write(
        &id.to_string(),
        perform_write_value_serial(central, id, data, without_response, service_uuids),
    )
    .await
}

async fn perform_write_value_serial(
    central: &Adapter,
    id: &PeripheralId,
    data: &[u8],
    without_response: bool,
    service_uuids: &[Uuid],
) -> Result<(), anyhow::Error> {
    log::trace!("Writing value to peripheral: {id:?}, data: {data:?}");
    let peripheral = match connected_peripheral(id).await {
        Some(peripheral) => peripheral,
        None => {
            let peripheral = find_peripheral(central, id).await?;
            peripheral.discover_services().await?;
            peripheral
        }
    };

    let chars = peripheral.characteristics();
    let (tx_char, write_type) =
        select_write_characteristic(chars.iter(), service_uuids, without_response).ok_or_else(
            || anyhow::anyhow!("Write characteristic not found for peripheral: {id:?}"),
        )?;

    if without_response != (write_type == WriteType::WithoutResponse) {
        log::debug!(
            "Requested BLE write mode is unavailable; using {write_type:?} for characteristic {}",
            tx_char.uuid
        );
    }

    for chunk in data.chunks(payload_limit(get_mtu(), peripheral.mtu())) {
        peripheral.write(tx_char, chunk, write_type).await?;
    }
    Ok(())
}

/// High-level async write helper.
pub async fn ble_write_value(
    id: &str,
    data: &[u8],
    without_response: bool,
    service_uuids: &[Uuid],
) {
    if let Err(error) = try_ble_write_value(id, data, without_response, service_uuids).await {
        log::error!("Write value process failed: {error:#}");
    }
}

/// Await the complete write, returning errors from any fragment.
pub async fn try_ble_write_value(
    id: &str,
    data: &[u8],
    without_response: bool,
    service_uuids: &[Uuid],
) -> anyhow::Result<()> {
    let central =
        get_central_adapter().ok_or_else(|| anyhow::anyhow!("No central adapter available"))?;
    let id = try_to_peripheral_id(id)?;
    perform_write_value(&central, &id, data, without_response, service_uuids).await
}

/// Synchronous write (offloaded to background task).
pub fn sync_write_value(
    id: &str,
    data: &[u8],
    without_response: bool,
    service_uuids: Vec<Uuid>,
) -> Result<(), anyhow::Error> {
    let id_clone = id.to_string();
    let data_clone = data.to_vec();
    spawn_any(async move {
        ble_write_value(&id_clone, &data_clone, without_response, &service_uuids).await;
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[tokio::test]
    async fn concurrent_frames_do_not_interleave_and_other_devices_can_write() {
        let fragments = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (resume_tx, resume_rx) = tokio::sync::oneshot::channel();
        let first_fragments = fragments.clone();
        let first = tokio::spawn(async move {
            serialized_write("fragmented-device", async move {
                first_fragments.lock().push((1, 0));
                started_tx.send(()).unwrap();
                resume_rx.await.unwrap();
                first_fragments.lock().push((1, 1));
            })
            .await;
        });
        started_rx.await.unwrap();

        let second_fragments = fragments.clone();
        let mut second = Box::pin(serialized_write("fragmented-device", async move {
            second_fragments.lock().push((2, 0));
            tokio::task::yield_now().await;
            second_fragments.lock().push((2, 1));
        }));
        assert!(futures::poll!(second.as_mut()).is_pending());
        assert_eq!(*fragments.lock(), vec![(1, 0)]);

        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            serialized_write("independent-device", async { 7 }),
        )
        .await
        .expect("A busy device must not block another device");
        resume_tx.send(()).unwrap();
        first.await.unwrap();
        second.await;
        assert_eq!(*fragments.lock(), vec![(1, 0), (1, 1), (2, 0), (2, 1)]);
    }

    #[tokio::test]
    async fn cancelled_writes_release_the_gate() {
        let mut active = Box::pin(serialized_write(
            "cancelled-device",
            std::future::pending::<()>(),
        ));
        assert!(futures::poll!(active.as_mut()).is_pending());
        let mut waiting = Box::pin(serialized_write("cancelled-device", async {}));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        drop(waiting);
        drop(active);

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            serialized_write("cancelled-device", async { Err::<(), _>("write failed") }),
        )
        .await
        .expect("Cancellation must release the transport gate");
        assert!(result.is_err());
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            serialized_write("cancelled-device", async {}),
        )
        .await
        .expect("A write error must release the transport gate");
    }

    #[test]
    fn writes_respect_both_limits_and_att_overhead() {
        assert_eq!(payload_limit(517, 23), 20);
        assert_eq!(payload_limit(517, 247), 244);
        assert_eq!(payload_limit(100, 247), 97);
        assert_eq!(payload_limit(517, 517), 512);
        assert_eq!(payload_limit(247, 0), 20);
    }

    fn uuid(value: u128) -> Uuid {
        Uuid::from_u128(value)
    }

    fn characteristic(service_uuid: Uuid, properties: CharPropFlags) -> Characteristic {
        Characteristic {
            uuid: uuid(2),
            service_uuid,
            properties,
            descriptors: BTreeSet::new(),
        }
    }

    #[test]
    fn follows_requested_mode_when_both_are_supported() {
        let service_uuid = uuid(1);
        let characteristic = characteristic(
            service_uuid,
            CharPropFlags::WRITE | CharPropFlags::WRITE_WITHOUT_RESPONSE,
        );

        let (_, write_type) =
            select_write_characteristic(std::iter::once(&characteristic), &[service_uuid], true)
                .unwrap();

        assert_eq!(write_type, WriteType::WithoutResponse);
    }

    #[test]
    fn falls_back_to_the_supported_write_mode() {
        let service_uuid = uuid(1);
        let characteristic = characteristic(service_uuid, CharPropFlags::WRITE);

        let (_, write_type) =
            select_write_characteristic(std::iter::once(&characteristic), &[service_uuid], true)
                .unwrap();

        assert_eq!(write_type, WriteType::WithResponse);
    }

    #[test]
    fn ignores_characteristics_from_other_services() {
        let service_uuid = uuid(1);
        let characteristic = characteristic(uuid(3), CharPropFlags::WRITE);

        assert!(
            select_write_characteristic(std::iter::once(&characteristic), &[service_uuid], false,)
                .is_none()
        );
    }
}
