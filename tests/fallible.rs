#[tokio::test]
async fn uninitialized_operations_fail_without_touching_hardware() {
    use bc_ble_core::{connect, write};
    let id = "00112233-4455-6677-8899-aabbccddeeff";
    assert!(connect::try_connect_ble_with_services(id, &[], false).await.is_err());
    assert!(connect::try_disconnect_ble(id).await.is_err());
    assert!(write::try_ble_write_value(id, &[1], false, &[]).await.is_err());
}
